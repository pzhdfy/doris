// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

#pragma once

#include <atomic>
#include <cstdint>
#include <memory>
#include <mutex>
#include <unordered_map>

#include "paimon_rust/paimon.h"
#include "util/uid_util.h"

namespace doris {

class QueryContext;

// Deleter turning the paimon-rust resource-context FFI handle into a
// shared_ptr. Freeing the context is safe while any read builder / read /
// stream built from it is still alive: the C bindings clone the context
// rather than borrow it (paimon_read_builder_with_resources), so this free
// only drops the registration's own reference.
struct PaimonResourceContextDeleter {
    void operator()(paimon_resource_context* context) const noexcept {
        paimon_resource_context_free(context);
    }
};

using PaimonResourceContextPtr = std::shared_ptr<paimon_resource_context>;

// One query's paimon-rust memory admission state, shared between all of the
// query's readers (scanner threads attach the context to their read builders)
// and their close paths (the final delta publication).
struct PaimonRustMemEntry {
    // The shared reservation budget every reader of this query admits its
    // reads against (paimon-rust's ResourceContext scheme: row groups are
    // admitted before IO against the reserved estimate, and an over-limit
    // admission fails the read with error code 6, ResourceExhausted). Kept
    // alive by this strong reference regardless of any single reader's
    // lifetime.
    PaimonResourceContextPtr context;
    // Reserved bytes already published into the query MemTracker on behalf
    // of this query's paimon reads. Exactly one publisher owns a given delta:
    // claim_paimon_mem_delta() hands a delta out only by moving `reserved`
    // from the last-published value to the freshly observed one under a CAS,
    // so every byte is published exactly once whichever reader claims it.
    std::atomic<int64_t> reserved {0};
    // Identity for logging and registry dedup. Keyed by UniqueId rather
    // than QueryContext* so a recycled address cannot alias a live query's
    // entry.
    UniqueId query_id {0, 0};
    // The query whose tracker the deltas are published into; weak so the
    // registry never pins a finished query's QueryContext alive.
    std::weak_ptr<QueryContext> query_ctx;
    // Readers currently sharing this entry; guarded by the registry's
    // _mutex. The entry leaves the registry when the count reaches zero,
    // but shared_ptrs held by readers keep the context itself alive until
    // the last one drops.
    int reader_refs = 0;
    // Whether the entry is currently in the registry; guarded by _mutex.
    // Makes unregister idempotent against the last-reader removal.
    bool registered = false;
};

// Current reserved bytes of the context, or -1 when the metrics call fails.
// The handle is a live FFI object, so the failure path is defensive only
// (the caller skips the publish on -1); the error itself is consumed by the
// .cpp definition so the FFI-owned message buffer is freed and the reason
// lands in the log instead of leaking. Defined in the .cpp: its error
// handling shares the TU-local consume_error with register_reader, which
// keeps logging.h and the error plumbing out of this header.
int64_t paimon_ctx_reserved_bytes(const PaimonResourceContextPtr& context);

// Claim the context's reserved change since the last claim, exclusively.
//
// Reads the context's current reserved bytes (an atomic snapshot inside
// paimon-rust) and moves `reserved` from the previously published value to
// that reading under a CAS loop. Returns the delta the caller now owns and
// must publish into the query MemTracker exactly once (sign included:
// negative deltas are row-group reservations released back). Returns 0 when
// nothing changed, when the metrics call failed, or when another publisher
// won the race -- the delta telescopes, so every byte is published exactly
// once regardless of which reader sees it.
//
// Declared here (and not TU-local in the .cpp) so the registry's unit tests
// can drive the CAS directly; all implementations live in the .cpp, where
// the error handling shares the TU-local consume_error with
// paimon_ctx_reserved_bytes.
int64_t claim_paimon_mem_delta(const std::shared_ptr<PaimonRustMemEntry>& entry);

// Per-query registry of paimon-rust memory admission state.
//
// Memory control on the paimon-rust read path is paimon-rust's
// ResourceContext scheme: the reader (BE) hands paimon-rust a per-query
// context carrying the query's memory limit, and every read admits its
// parquet row groups against the context's reservation estimate BEFORE the
// IO happens -- an over-limit admission terminates the read stream with
// paimon error code 6 (ResourceExhausted), which the reader surfaces as
// Status::MemoryLimitExceeded. The limit is thus enforced inside rust, at
// admission time, with none of the "allocate first, observe later" window.
//
// All readers of one query must share ONE budget, or each scanner would
// admit against the full limit and the query could exceed it N-fold; this
// registry is the shared anchor. The readers publish the reserved bytes
// into the query MemTracker at block boundaries (see
// PaimonRustTableReader::_publish_reserved_delta) and the final delta on
// close. Known limitation, accepted deliberately: a reader blocked inside
// one long next() publishes nothing until it returns, so the reservation of
// an in-flight merge-on-read batch is invisible to the query tracker for
// that duration (bounded by the admission estimate, which covers row groups
// but not merge buffers). Entries leave the registry through unregister --
// which both the reader close and the reader destructor call, idempotently
// -- and, as the only backstop, a lazy purge on the next new query's
// registration drops entries whose query is already gone (a reader whose
// unregister somehow never ran -- a leaked scanner object -- cannot
// accumulate beyond that).
class PaimonRustMemRegistry {
public:
    static PaimonRustMemRegistry* instance();

    // Registers one reader of a query. All readers of a query share one
    // entry (and thus one resource context carrying the query's memory
    // limit, read once at first registration: <= 0 means unlimited here).
    // query_ctx is weak on purpose (a strong reference would pin a finished
    // query alive). Returns null only if the context cannot be created (the
    // reader then runs without admission control rather than failing).
    std::shared_ptr<PaimonRustMemEntry> register_reader(std::weak_ptr<QueryContext> query_ctx);

    // Called from the reader close path: drops this reader's reference and,
    // for the last one, publishes a final delta and removes the entry.
    // Idempotent against duplicate drops.
    void unregister_reader(const std::shared_ptr<PaimonRustMemEntry>& entry);

    // Number of live entries. For tests and diagnostics; not used in the
    // scan path itself.
    size_t entry_count() {
        std::lock_guard<std::mutex> lock(_mutex);
        return _entries_by_query.size();
    }

private:
    // Guards _entries_by_query (and the reader_refs / registered bookkeeping
    // inside each entry). ONLY that bookkeeping runs under it: every FFI
    // call (resource-context creation, reserved-bytes metrics reads) and
    // every tracker charge runs outside the lock -- register creates the
    // context before re-taking the lock to insert, and unregister publishes
    // the final delta after releasing it.
    std::mutex _mutex;
    std::unordered_map<UniqueId, std::shared_ptr<PaimonRustMemEntry>> _entries_by_query;
};

} // namespace doris
