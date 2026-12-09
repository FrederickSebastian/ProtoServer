#include "../mqserver/exchange.hpp"

#include <cstdlib>
#include <filesystem>
#include <gtest/gtest.h>

namespace
{
using Args = google::protobuf::Map<std::string, std::string>;

class ExchangeManagerTest : public testing::Test
{
protected:
    void SetUp() override
    {
        std::string pattern =
            (std::filesystem::temp_directory_path() / "protoserver-exchange-XXXXXX").string();
        const char *directory = mkdtemp(pattern.data());
        ASSERT_NE(directory, nullptr);
        _directory = directory;
        _db = (_directory / "metadata" / "exchange.db").string();
    }

    void TearDown() override
    {
        if (_directory.empty())
            return;
        std::error_code error;
        std::filesystem::remove_all(_directory, error);
        EXPECT_FALSE(error) << error.message();
    }

    std::filesystem::path _directory;
    std::string _db;
};

TEST(ExchangeTest, EmptyArgsSerializeToEmptyString)
{
    const Exchange exchange;
    EXPECT_TRUE(exchange.GetArgs().empty());
}

TEST(ExchangeTest, ArgsRoundTripWithoutDependingOnMapOrder)
{
    Exchange original;
    original.SetArgs("alternate=route=one&empty=&malformed&");
    EXPECT_EQ(original._other_args.size(), 2u);

    Exchange restored;
    restored.SetArgs(original.GetArgs());
    ASSERT_EQ(restored._other_args.size(), 2u);
    EXPECT_EQ(restored._other_args.at("alternate"), "route=one");
    EXPECT_EQ(restored._other_args.at("empty"), "");
}

TEST_F(ExchangeManagerTest, DeclaresAndFindsExchanges)
{
    ExchangeManager manager(_db);
    EXPECT_EQ(manager.Size(), 0u);
    EXPECT_FALSE(manager.Exists("missing"));
    EXPECT_EQ(manager.SelectExchange("missing"), nullptr);

    Args args;
    args["alternate"] = "original";
    ASSERT_TRUE(manager.DeclareExchange("events", frederick::DIRECT, false, true, &args));
    args["alternate"] = "changed";
    ASSERT_TRUE(manager.DeclareExchange("events", frederick::TOPIC, true, false, &args));
    ASSERT_TRUE(manager.DeclareExchange("audit", frederick::FANOUT, false, false, nullptr));

    EXPECT_EQ(manager.Size(), 2u);
    EXPECT_TRUE(manager.Exists("events"));
    const auto exchange = manager.SelectExchange("events");
    ASSERT_NE(exchange, nullptr);
    EXPECT_EQ(exchange->_name, "events");
    EXPECT_EQ(exchange->_type, frederick::DIRECT);
    EXPECT_FALSE(exchange->_durable);
    EXPECT_TRUE(exchange->_auto_delete);
    ASSERT_EQ(exchange->_other_args.count("alternate"), 1u);
    EXPECT_EQ(exchange->_other_args.at("alternate"), "original");

    const auto audit = manager.SelectExchange("audit");
    ASSERT_NE(audit, nullptr);
    EXPECT_TRUE(audit->_other_args.empty());
}

TEST_F(ExchangeManagerTest, RecoversOnlyDurableExchangesWithAllFields)
{
    {
        ExchangeManager manager(_db);
        Args args;
        args["alternate"] = "team's=backup";
        args["empty"] = "";
        ASSERT_TRUE(manager.DeclareExchange("team's events", frederick::TOPIC, true, true, &args));
        ASSERT_TRUE(manager.DeclareExchange("audit", frederick::FANOUT, true, false, nullptr));
        ASSERT_TRUE(manager.DeclareExchange("temporary", frederick::DIRECT, false, false, nullptr));
    }

    ExchangeManager recovered(_db);
    EXPECT_EQ(recovered.Size(), 2u);
    EXPECT_FALSE(recovered.Exists("temporary"));
    const auto exchange = recovered.SelectExchange("team's events");
    ASSERT_NE(exchange, nullptr);
    EXPECT_EQ(exchange->_name, "team's events");
    EXPECT_EQ(exchange->_type, frederick::TOPIC);
    EXPECT_TRUE(exchange->_durable);
    EXPECT_TRUE(exchange->_auto_delete);
    ASSERT_EQ(exchange->_other_args.size(), 2u);
    ASSERT_EQ(exchange->_other_args.count("alternate"), 1u);
    ASSERT_EQ(exchange->_other_args.count("empty"), 1u);
    EXPECT_EQ(exchange->_other_args.at("alternate"), "team's=backup");
    EXPECT_EQ(exchange->_other_args.at("empty"), "");

    const auto audit = recovered.SelectExchange("audit");
    ASSERT_NE(audit, nullptr);
    EXPECT_EQ(audit->_type, frederick::FANOUT);
    EXPECT_FALSE(audit->_auto_delete);
    EXPECT_TRUE(audit->_other_args.empty());
}

TEST_F(ExchangeManagerTest, DeletesDurableAndTransientExchanges)
{
    {
        ExchangeManager manager(_db);
        ASSERT_TRUE(manager.DeclareExchange("team's events", frederick::TOPIC, true, false, nullptr));
        ASSERT_TRUE(manager.DeclareExchange("temporary", frederick::DIRECT, false, false, nullptr));
        ASSERT_TRUE(manager.DeclareExchange("keep", frederick::DIRECT, true, false, nullptr));

        manager.DeleteExchange("team's events");
        manager.DeleteExchange("temporary");
        manager.DeleteExchange("missing");
        manager.DeleteExchange("team's events");
        EXPECT_EQ(manager.Size(), 1u);
        EXPECT_EQ(manager.SelectExchange("team's events"), nullptr);
        EXPECT_FALSE(manager.Exists("temporary"));
    }

    ExchangeManager recovered(_db);
    EXPECT_EQ(recovered.Size(), 1u);
    EXPECT_FALSE(recovered.Exists("team's events"));
    EXPECT_TRUE(recovered.Exists("keep"));
}

TEST_F(ExchangeManagerTest, CanDeclareDurableExchangeAfterClear)
{
    {
        ExchangeManager manager(_db);
        ASSERT_TRUE(manager.DeclareExchange("old", frederick::TOPIC, true, false, nullptr));
        ASSERT_TRUE(manager.DeclareExchange("temporary", frederick::DIRECT, false, false, nullptr));
        manager.Clear();
        manager.Clear();
        EXPECT_EQ(manager.Size(), 0u);
        ASSERT_TRUE(manager.DeclareExchange("new", frederick::FANOUT, true, false, nullptr));
    }

    ExchangeManager recovered(_db);
    EXPECT_EQ(recovered.Size(), 1u);
    EXPECT_FALSE(recovered.Exists("old"));
    EXPECT_TRUE(recovered.Exists("new"));
}

TEST_F(ExchangeManagerTest, FailedDurableWritesKeepMemoryConsistent)
{
    ExchangeManager manager(_db);
    ASSERT_TRUE(manager.DeclareExchange("keep", frederick::DIRECT, true, false, nullptr));

    SqliteHelper blocker(_db);
    ASSERT_TRUE(blocker.open());
    const std::unique_ptr<sqlite3, decltype(&sqlite3_close_v2)> connection(
        blocker.handle(), sqlite3_close_v2);
    ASSERT_TRUE(blocker.exec("begin immediate", nullptr, nullptr));

    EXPECT_FALSE(manager.DeclareExchange("blocked", frederick::DIRECT, true, false, nullptr));
    EXPECT_FALSE(manager.Exists("blocked"));
    manager.DeleteExchange("keep");
    EXPECT_TRUE(manager.Exists("keep"));
    manager.Clear();
    EXPECT_TRUE(manager.Exists("keep"));

    ASSERT_TRUE(blocker.exec("rollback", nullptr, nullptr));
    EXPECT_TRUE(manager.DeclareExchange("blocked", frederick::DIRECT, true, false, nullptr));
    manager.DeleteExchange("keep");
    EXPECT_FALSE(manager.Exists("keep"));

    ExchangeManager recovered(_db);
    EXPECT_EQ(recovered.Size(), 1u);
    EXPECT_TRUE(recovered.Exists("blocked"));
}
}

int main(int argc, char **argv)
{
    testing::InitGoogleTest(&argc, argv);
    return RUN_ALL_TESTS();
}

