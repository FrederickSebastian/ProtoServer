#include "../mqserver/mqqueue.hpp"

#include <cstdlib>
#include <filesystem>
#include <gtest/gtest.h>

namespace
{
using Args = google::protobuf::Map<std::string, std::string>;

class QueueDatabaseTest : public testing::Test
{
protected:
    void SetUp() override
    {
        std::string pattern =
            (std::filesystem::temp_directory_path() / "protoserver-queue-XXXXXX").string();
        const char *directory = mkdtemp(pattern.data());
        ASSERT_NE(directory, nullptr);
        _directory = directory;
        _db = (_directory / "metadata" / "queue.db").string();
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

TEST(queue_test, insert_test)
{
    MsgQueueManager manager(":memory:");
    google::protobuf::Map<std::string, std::string> map{};
    ASSERT_TRUE(manager.DeclareQueue("que1", false, false, false, map));
    EXPECT_TRUE(manager.Exists("que1"));
    EXPECT_EQ(manager.Size(), 1u);
}

TEST(queue_test, select_test)
{
    const std::string dbfile = "./data/meta.db";
    const google::protobuf::Map<std::string, std::string> args{};
    {
        MsgQueueManager manager(dbfile);
        ASSERT_TRUE(manager.DeclareQueue("que1", false, false, false, args));
        ASSERT_TRUE(manager.DeclareQueue("que2", true, false, false, args));
        ASSERT_TRUE(manager.DeclareQueue("que3", true, false, false, args));
    }

    MsgQueueManager recovered(dbfile);
    EXPECT_FALSE(recovered.Exists("que1"));
    EXPECT_TRUE(recovered.Exists("que2"));
    EXPECT_TRUE(recovered.Exists("que3"));
}

TEST(queue_test, ArgumentsRoundTrip)
{
    MsgQueue queue;
    EXPECT_TRUE(queue.GetArgs().empty());
    queue.SetArgs("route=value=one&empty=&malformed&");

    MsgQueue restored;
    restored.SetArgs(queue.GetArgs());
    ASSERT_EQ(restored._args.size(), 2u);
    ASSERT_EQ(restored._args.count("route"), 1u);
    ASSERT_EQ(restored._args.count("empty"), 1u);
    EXPECT_EQ(restored._args.at("route"), "value=one");
    EXPECT_EQ(restored._args.at("empty"), "");
}

TEST(queue_test, SelectsQueueAndListsAllQueues)
{
    MsgQueueManager manager(":memory:");
    EXPECT_EQ(manager.Size(), 0u);
    EXPECT_FALSE(manager.Exists("missing"));
    EXPECT_EQ(manager.SelectQueue("missing"), nullptr);
    EXPECT_TRUE(manager.allQueues().empty());

    Args args;
    args["route"] = "original";
    ASSERT_TRUE(manager.DeclareQueue("events", false, true, true, args));
    ASSERT_TRUE(manager.DeclareQueue("events", true, false, false, {}));
    ASSERT_TRUE(manager.DeclareQueue("audit", false, false, false, {}));

    const auto queue = manager.SelectQueue("events");
    ASSERT_NE(queue, nullptr);
    EXPECT_EQ(queue->_name, "events");
    EXPECT_FALSE(queue->_durable);
    EXPECT_TRUE(queue->_exclusive);
    EXPECT_TRUE(queue->_auto_delete);
    ASSERT_EQ(queue->_args.count("route"), 1u);
    EXPECT_EQ(queue->_args.at("route"), "original");

    auto queues = manager.allQueues();
    ASSERT_EQ(queues.size(), 2u);
    ASSERT_EQ(queues.count("events"), 1u);
    EXPECT_EQ(queues.at("events"), queue);
    EXPECT_EQ(queues.count("audit"), 1u);
    queues.erase("events");
    EXPECT_TRUE(manager.Exists("events"));
    EXPECT_EQ(manager.Size(), 2u);
}

TEST_F(QueueDatabaseTest, MapperCreatesRecoversAndRemovesRows)
{
    MsgQueueMapper mapper(_db);
    EXPECT_TRUE(mapper.Recovery().empty());

    Args args;
    args["route"] = "team's=backup";
    auto queue = std::make_shared<MsgQueue>("team's queue", true, true, true, args);
    ASSERT_TRUE(mapper.Insert(queue));
    EXPECT_FALSE(mapper.Insert(queue));
    mapper.CreateTable();

    const auto queues = mapper.Recovery();
    ASSERT_EQ(queues.size(), 1u);
    ASSERT_EQ(queues.count(queue->_name), 1u);
    const auto &restored = queues.at(queue->_name);
    ASSERT_NE(restored, nullptr);
    EXPECT_EQ(restored->_name, queue->_name);
    EXPECT_TRUE(restored->_durable);
    EXPECT_TRUE(restored->_exclusive);
    EXPECT_TRUE(restored->_auto_delete);
    ASSERT_EQ(restored->_args.count("route"), 1u);
    EXPECT_EQ(restored->_args.at("route"), "team's=backup");

    ASSERT_TRUE(mapper.Remove(queue->_name));
    EXPECT_TRUE(mapper.Recovery().empty());
    ASSERT_TRUE(mapper.Insert(queue));
    ASSERT_TRUE(mapper.RemoveAll());
    EXPECT_TRUE(mapper.Recovery().empty());
}

TEST_F(QueueDatabaseTest, DeletesDurableAndTransientQueues)
{
    {
        MsgQueueManager manager(_db);
        ASSERT_TRUE(manager.DeclareQueue("durable", true, false, false, {}));
        ASSERT_TRUE(manager.DeclareQueue("temporary", false, false, false, {}));
        ASSERT_TRUE(manager.DeclareQueue("keep", true, false, false, {}));

        manager.DeleteQueue("missing");
        EXPECT_EQ(manager.Size(), 3u);
        manager.DeleteQueue("durable");
        manager.DeleteQueue("temporary");
        manager.DeleteQueue("durable");
        EXPECT_EQ(manager.Size(), 1u);
        EXPECT_EQ(manager.SelectQueue("durable"), nullptr);
        EXPECT_FALSE(manager.Exists("temporary"));
    }

    MsgQueueManager recovered(_db);
    EXPECT_EQ(recovered.Size(), 1u);
    EXPECT_TRUE(recovered.Exists("keep"));
    EXPECT_FALSE(recovered.Exists("durable"));
}

TEST_F(QueueDatabaseTest, ClearsAndCanDeclareAgain)
{
    {
        MsgQueueManager manager(_db);
        ASSERT_TRUE(manager.DeclareQueue("old", true, false, false, {}));
        ASSERT_TRUE(manager.DeclareQueue("temporary", false, false, false, {}));
        manager.Clear();
        manager.Clear();
        EXPECT_EQ(manager.Size(), 0u);
        EXPECT_TRUE(manager.allQueues().empty());
        ASSERT_TRUE(manager.DeclareQueue("new", true, false, false, {}));
    }

    MsgQueueManager recovered(_db);
    EXPECT_EQ(recovered.Size(), 1u);
    EXPECT_FALSE(recovered.Exists("old"));
    EXPECT_TRUE(recovered.Exists("new"));
}

TEST_F(QueueDatabaseTest, FailedDurableWritesKeepMemoryConsistent)
{
    MsgQueueManager manager(_db);
    ASSERT_TRUE(manager.DeclareQueue("keep", true, false, false, {}));

    SqliteHelper blocker(_db);
    ASSERT_TRUE(blocker.open());
    const std::unique_ptr<sqlite3, decltype(&sqlite3_close_v2)> connection(
        blocker.handle(), sqlite3_close_v2);
    ASSERT_TRUE(blocker.exec("begin immediate", nullptr, nullptr));

    EXPECT_FALSE(manager.DeclareQueue("blocked", true, false, false, {}));
    EXPECT_FALSE(manager.Exists("blocked"));
    manager.DeleteQueue("keep");
    EXPECT_TRUE(manager.Exists("keep"));
    manager.Clear();
    EXPECT_TRUE(manager.Exists("keep"));

    ASSERT_TRUE(blocker.exec("rollback", nullptr, nullptr));
    manager.DeleteQueue("keep");
    EXPECT_FALSE(manager.Exists("keep"));
    ASSERT_TRUE(manager.DeclareQueue("blocked", true, false, false, {}));

    MsgQueueManager recovered(_db);
    EXPECT_EQ(recovered.Size(), 1u);
    EXPECT_TRUE(recovered.Exists("blocked"));
}
}

int main(int argc, char *argv[])
{
    testing::InitGoogleTest(&argc, argv);
    return RUN_ALL_TESTS();
}
