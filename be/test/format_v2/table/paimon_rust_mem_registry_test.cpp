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

#include "format_v2/table/paimon_rust_mem_registry.h"

#include <gen_cpp/PaloInternalService_types.h>
#include <gtest/gtest.h>

#include <memory>

#include "runtime/exec_env.h"
#include "runtime/query_context.h"
#include "testutil/mock/mock_query_context.h"
#include "util/uid_util.h"

namespace doris {

// The context's reserved bytes are driven by paimon-rust's admission scheme
// (row-group reservations charged before the IO during a real read) -- there
// is no FFI that moves the reserved bytes from C++, so the exactly-once
// concurrency property of claim_paimon_mem_delta (two racing publishers, one
// delta) cannot be driven from a C++ unit test against a real read; what CAN
// be covered here is everything around it: claim on a null / contextless
// entry, context ownership and lifetime, the per-query sharing and register
// / unregister accounting.
TEST(PaimonRustMemRegistryTest, ClaimOnNullEntryIsZero) {
    EXPECT_EQ(claim_paimon_mem_delta(nullptr), 0);
    EXPECT_EQ(paimon_ctx_reserved_bytes(nullptr), 0);

    // An entry without a context (never happens through register_reader,
    // but the claim guard must hold for hand-built entries too).
    auto entry = std::make_shared<PaimonRustMemEntry>();
    EXPECT_EQ(claim_paimon_mem_delta(entry), 0);
}

// The entry owns a strong reference to the resource context, so it stays
// readable even after the reader side is gone. Dropping the reader-side
// reference must not destroy the context; unregistering must destroy it
// exactly once (on whichever thread holds the last reference) with no
// double free.
TEST(PaimonRustMemRegistryTest, EntryKeepsContextAlivePastReaderSideReset) {
    paimon_result_resource_context ctx_res = paimon_resource_context_create(INT64_MAX);
    ASSERT_EQ(ctx_res.error, nullptr);
    auto context = PaimonResourceContextPtr(ctx_res.context, PaimonResourceContextDeleter {});
    auto entry = std::make_shared<PaimonRustMemEntry>();
    entry->context = context;

    // Reader side goes away first.
    context.reset();

    // The entry still holds the only context reference: claims read the
    // reserved bytes through it fine (a fresh context has nothing admitted).
    EXPECT_EQ(claim_paimon_mem_delta(entry), 0);
    EXPECT_EQ(paimon_ctx_reserved_bytes(entry->context), 0);

    // Last reference drops on this thread -- exactly one destroy, the
    // shared_ptr deleter's single-ownership guarantee that keeps the FFI
    // handle from being double-freed.
    entry->context.reset();
    entry.reset();
}

// A reader registering against a query whose context is already gone gets
// a standalone (never registered) entry: it still carries a usable resource
// context for the reader to attach, but never enters the registry and
// publishes nothing.
TEST(PaimonRustMemRegistryTest, DeadQueryRegistersStandaloneEntry) {
    auto* registry = PaimonRustMemRegistry::instance();
    const size_t before = registry->entry_count();

    auto entry = registry->register_reader(std::weak_ptr<QueryContext> {});
    EXPECT_NE(entry, nullptr);
    EXPECT_NE(entry->context, nullptr);
    EXPECT_EQ(before, registry->entry_count())
            << "an entry with an expired query must not enter the registry";

    // Unregistering it is a no-op (idempotent, never registered).
    registry->unregister_reader(entry);
    registry->unregister_reader(entry);
    EXPECT_EQ(before, registry->entry_count());
}

class PaimonRustMemRegistryQueryTest : public testing::Test {
protected:
    static TUniqueId test_tuid(int64_t hi, int64_t lo) {
        TUniqueId id;
        id.__set_hi(hi);
        id.__set_lo(lo);
        return id;
    }

    static std::shared_ptr<QueryContext> make_query_ctx(TUniqueId id) {
        TQueryOptions options;
        options.__set_query_type(TQueryType::SELECT);
        // Nonzero: the QueryContext ctor DCHECKs the report FE address is
        // valid (nonempty hostname, nonzero port).
        TNetworkAddress fe_address;
        fe_address.hostname = "127.0.0.1";
        fe_address.port = 1;
        return MockQueryContext::create(id, ExecEnv::GetInstance(), options, fe_address, true,
                                        fe_address, QuerySource::INTERNAL_FRONTEND);
    }

    void SetUp() override { _query_ctx = make_query_ctx(test_tuid(1, 2)); }

    std::shared_ptr<QueryContext> _query_ctx;
};

// All readers of one query share a single registry entry (and through it a
// single resource context carrying the query's limit); the entry leaves the
// registry with the last reader's unregister, and unregister is idempotent
// against duplicate drops.
TEST_F(PaimonRustMemRegistryQueryTest, ReadersShareEntryPerQuery) {
    auto* registry = PaimonRustMemRegistry::instance();
    const size_t before = registry->entry_count();

    auto entry_a = registry->register_reader(_query_ctx);
    auto entry_b = registry->register_reader(_query_ctx);
    EXPECT_EQ(entry_a, entry_b) << "all readers of a query must share one entry";
    EXPECT_EQ(entry_a->context, entry_b->context);
    EXPECT_EQ(UniqueId(_query_ctx->query_id()), entry_a->query_id);
    EXPECT_EQ(registry->entry_count(), before + 1);

    // First reader unregisters: the query still has a reader, so the entry
    // must stay (the shared context must not be freed out from under the
    // surviving reader).
    registry->unregister_reader(entry_a);
    EXPECT_EQ(registry->entry_count(), before + 1);
    EXPECT_NE(entry_b->context, nullptr);

    // A second query gets its own entry and context.
    auto other_ctx = make_query_ctx(test_tuid(3, 4));
    auto entry_c = registry->register_reader(other_ctx);
    EXPECT_NE(entry_c, nullptr);
    EXPECT_NE(entry_c, entry_b);
    EXPECT_EQ(registry->entry_count(), before + 2);

    // Last readers unregister: both entries leave the registry. Repeat the
    // unregister -- a no-op that must not crash or resurrect anything.
    registry->unregister_reader(entry_b);
    registry->unregister_reader(entry_b);
    registry->unregister_reader(entry_c);
    registry->unregister_reader(entry_c);
    EXPECT_EQ(registry->entry_count(), before);
}

// The lazy purge is the registry's residue bound: an entry whose reader
// never unregisters (a leaked scanner object -- the only way to skip both
// the close and the destructor calls) is dropped by the next new query's
// registration, and the leaked reader's late unregister takes the
// not-registered no-op path without publishing into a dead tracker.
TEST_F(PaimonRustMemRegistryQueryTest, LazyPurgeOnRegistrationRemovesDeadQueryEntries) {
    auto* registry = PaimonRustMemRegistry::instance();
    const size_t before = registry->entry_count();

    auto leaked_reader_entry = registry->register_reader(_query_ctx);
    EXPECT_EQ(registry->entry_count(), before + 1);

    // The query finishes while its reader is still alive, and the reader
    // never unregisters (leaked).
    _query_ctx.reset();

    // The next new query's registration takes the slow path and purges the
    // dead query's entry.
    auto other_ctx = make_query_ctx(test_tuid(5, 6));
    auto other_entry = registry->register_reader(other_ctx);
    EXPECT_NE(other_entry, nullptr);
    EXPECT_EQ(registry->entry_count(), before + 1)
            << "the dead query's leaked entry must be purged by the next registration";

    // The leaked reader's context stays alive through its own shared_ptr --
    // the purge never frees something a live reader may still read through.
    EXPECT_NE(leaked_reader_entry->context, nullptr);

    // A late unregister of the purged entry is an idempotent no-op.
    registry->unregister_reader(leaked_reader_entry);
    EXPECT_EQ(registry->entry_count(), before + 1);

    registry->unregister_reader(other_entry);
    EXPECT_EQ(registry->entry_count(), before);
}

} // namespace doris
