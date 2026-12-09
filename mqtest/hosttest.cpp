#include <iostream>
#include "../mqserver/host.hpp"
#include <gtest/gtest.h>
#include <memory>
#include <cstdlib>
#include <filesystem>

// std::shared_ptr<VirtualHost> host;

// class HostTest : public testing::Environment
class HostTest : public testing::Test
{
// public:
protected:
    std::filesystem::path directory;
    std::shared_ptr<VirtualHost> host;

    void RestartHost()
    {
        host.reset();
        host = std::make_shared<VirtualHost>("testhost", (directory / "data1").string(),
                                            (directory / "dbfile").string());
    }

    virtual void SetUp(void) override
    {
        // host = std::make_shared<VirtualHost>("testhost", "data1", "dbfile");
        std::string pattern =
            (std::filesystem::temp_directory_path() / "protoserver-host-XXXXXX").string();
        const char *path = mkdtemp(pattern.data());
        ASSERT_NE(path, nullptr);
        directory = path;
        RestartHost();
    }
    virtual void TearDown(void) override
    {
        //host->Clear();
        host.reset();
        if (!directory.empty())
        {
            std::error_code error;
            std::filesystem::remove_all(directory, error);
            EXPECT_FALSE(error) << error.message();
        }
    }
};

// TEST(hosttest, declaer_exchange)
TEST_F(HostTest, declaer_exchange)
{
    //host->DeclareExchange("exch1", frederick::ExchangeType::DIRECT, true, true, 
    //google::protobuf::Map<std::string, std::string>());
    ASSERT_TRUE(host->DeclareExchange("exch1", frederick::ExchangeType::DIRECT, true, true, {}));
    ASSERT_EQ(host->ExistExchange("exch1"), true);
    host->DeclareExchange("exch2", frederick::ExchangeType::DIRECT, false, true,
                          google::protobuf::Map<std::string, std::string>());
    ASSERT_EQ(host->ExistExchange("exch2"), true);
    host->DeleteExchange("exch2");
    ASSERT_EQ(host->ExistExchange("exch2"), false);
}

// TEST(hosttest, queue)
TEST_F(HostTest, queue)
{
    //host->DeclaerQueue("queue1", true, true, true,
                       //google::protobuf::Map<std::string, std::string>());
    ASSERT_TRUE(host->DeclaerQueue("queue1", true, true, true, {}));
    host->DeclaerQueue("queue2", false, true, true,
                       google::protobuf::Map<std::string, std::string>());
    ASSERT_EQ(host->ExistQueue("queue1"), true);
    ASSERT_EQ(host->ExistQueue("queue2"), true);
    host->DeleteQueue("queue2");
    ASSERT_EQ(host->ExistQueue("queue2"), false);
}

// TEST(hosttest, bind)
TEST_F(HostTest, bind)
{
    ASSERT_TRUE(host->DeclareExchange("exch1", frederick::ExchangeType::DIRECT, true, true, {}));
    ASSERT_TRUE(host->DeclaerQueue("queue1", true, true, true, {}));
    host->Bind("exch1", "queue1", "test");
    ASSERT_EQ(host->ExistBinding("exch1", "queue1"), true);
    host->UnBind("exch1", "queue1");
    ASSERT_EQ(host->ExistBinding("exch1", "queue1"), false);
}

TEST_F(HostTest, LooksUpExchangeQueuesAndBindings)
{
    google::protobuf::Map<std::string, std::string> args;
    args["test-key"] = "test-value";
    ASSERT_TRUE(host->DeclareExchange("exch", frederick::ExchangeType::TOPIC, true, false, args));
    ASSERT_TRUE(host->DeclaerQueue("queue", true, false, true, args));
    ASSERT_TRUE(host->Bind("exch", "queue", "news.*"));

    const auto exchange = host->SelectExchange("exch");
    ASSERT_NE(exchange, nullptr);
    EXPECT_EQ(exchange->_name, "exch");
    EXPECT_EQ(exchange->_type, frederick::ExchangeType::TOPIC);
    EXPECT_TRUE(exchange->_durable);
    EXPECT_FALSE(exchange->_auto_delete);
    ASSERT_EQ(exchange->_other_args.count("test-key"), 1u);
    EXPECT_EQ(exchange->_other_args.at("test-key"), "test-value");
    EXPECT_EQ(host->SelectExchange("missing"), nullptr);

    const auto queues = host->AllQueues();
    ASSERT_EQ(queues.size(), 1u);
    ASSERT_EQ(queues.count("queue"), 1u);
    const auto &queue = queues.at("queue");
    ASSERT_NE(queue, nullptr);
    EXPECT_TRUE(queue->_durable);
    EXPECT_FALSE(queue->_exclusive);
    EXPECT_TRUE(queue->_auto_delete);
    ASSERT_EQ(queue->_args.count("test-key"), 1u);
    EXPECT_EQ(queue->_args.at("test-key"), "test-value");

    const auto bindings = host->ExchangeBindings("exch");
    ASSERT_EQ(bindings.size(), 1u);
    ASSERT_EQ(bindings.count("queue"), 1u);
    ASSERT_NE(bindings.at("queue"), nullptr);
    EXPECT_EQ(bindings.at("queue")->_binding_key, "news.*");
    EXPECT_TRUE(host->ExchangeBindings("missing").empty());
}

TEST_F(HostTest, RejectsMissingExchangeOrQueue)
{
    ASSERT_TRUE(host->DeclareExchange("exch", frederick::ExchangeType::DIRECT, true, false, {}));
    ASSERT_TRUE(host->DeclaerQueue("queue", true, false, false, {}));
    EXPECT_FALSE(host->Bind("missing", "queue", "key"));
    EXPECT_FALSE(host->Bind("exch", "missing", "key"));
    EXPECT_TRUE(host->ExchangeBindings("exch").empty());
    EXPECT_FALSE(host->BasicPublish("missing", nullptr, "message"));
    EXPECT_EQ(host->BasicConsume("missing"), nullptr);
    EXPECT_NO_THROW(host->BasicAck("missing", "message-id"));
}

TEST_F(HostTest, PublishesAndConsumesInOrder)
{
    ASSERT_TRUE(host->DeclaerQueue("queue", false, false, false, {}));
    EXPECT_EQ(host->BasicConsume("queue"), nullptr);

    frederick::BasicProperties properties;
    properties.set_id("message-id");
    properties.set_delivery_mode(frederick::DeliveryMode::DURABLE);
    properties.set_routing_key("news.music");
    ASSERT_TRUE(host->BasicPublish("queue", &properties, "first"));
    ASSERT_TRUE(host->BasicPublish("queue", nullptr, "second"));

    const auto first = host->BasicConsume("queue");
    ASSERT_NE(first, nullptr);
    EXPECT_EQ(first->payload().body(), "first");
    EXPECT_EQ(first->payload().properties().id(), properties.id());
    EXPECT_EQ(first->payload().properties().routing_key(), properties.routing_key());
    EXPECT_EQ(first->payload().properties().delivery_mode(), frederick::DeliveryMode::UNDURABLE);

    const auto second = host->BasicConsume("queue");
    ASSERT_NE(second, nullptr);
    EXPECT_EQ(second->payload().body(), "second");
    EXPECT_FALSE(second->payload().properties().id().empty());
    EXPECT_EQ(host->BasicConsume("queue"), nullptr);
}

TEST_F(HostTest, RecoversDurableStateAndUnacknowledgedMessages)
{
    ASSERT_TRUE(host->DeclareExchange("exch", frederick::ExchangeType::DIRECT, true, false, {}));
    ASSERT_TRUE(host->DeclareExchange("transient-exch", frederick::ExchangeType::DIRECT, false, false, {}));
    ASSERT_TRUE(host->DeclaerQueue("queue", true, false, false, {}));
    ASSERT_TRUE(host->DeclaerQueue("transient-queue", false, false, false, {}));
    ASSERT_TRUE(host->Bind("exch", "queue", "key"));
    ASSERT_TRUE(host->Bind("transient-exch", "queue", "key"));

    frederick::BasicProperties transient;
    transient.set_id("transient-id");
    transient.set_delivery_mode(frederick::DeliveryMode::UNDURABLE);
    ASSERT_TRUE(host->BasicPublish("queue", &transient, "transient"));
    ASSERT_TRUE(host->BasicPublish("queue", nullptr, "acknowledged"));
    ASSERT_TRUE(host->BasicPublish("queue", nullptr, "unacknowledged"));
    EXPECT_NO_THROW(host->BasicAck("queue", "unknown-id"));

    const auto first = host->BasicConsume("queue");
    ASSERT_NE(first, nullptr);
    ASSERT_EQ(first->payload().body(), "transient");
    const auto acknowledged = host->BasicConsume("queue");
    ASSERT_NE(acknowledged, nullptr);
    ASSERT_EQ(acknowledged->payload().body(), "acknowledged");
    host->BasicAck("queue", acknowledged->payload().properties().id());
    const auto unacknowledged = host->BasicConsume("queue");
    ASSERT_NE(unacknowledged, nullptr);
    ASSERT_EQ(unacknowledged->payload().body(), "unacknowledged");

    RestartHost();
    EXPECT_TRUE(host->ExistExchange("exch"));
    EXPECT_FALSE(host->ExistExchange("transient-exch"));
    EXPECT_TRUE(host->ExistQueue("queue"));
    EXPECT_FALSE(host->ExistQueue("transient-queue"));
    EXPECT_TRUE(host->ExistBinding("exch", "queue"));
    EXPECT_FALSE(host->ExistBinding("transient-exch", "queue"));
    const auto recovered = host->BasicConsume("queue");
    ASSERT_NE(recovered, nullptr);
    EXPECT_EQ(recovered->payload().body(), "unacknowledged");
    EXPECT_EQ(recovered->payload().properties().id(), unacknowledged->payload().properties().id());
    EXPECT_EQ(recovered->payload().properties().delivery_mode(), frederick::DeliveryMode::DURABLE);
    EXPECT_EQ(host->BasicConsume("queue"), nullptr);
}

TEST_F(HostTest, DeletingExchangeRemovesItsBindings)
{
    ASSERT_TRUE(host->DeclareExchange("exch", frederick::ExchangeType::DIRECT, true, false, {}));
    ASSERT_TRUE(host->DeclaerQueue("queue", true, false, false, {}));
    ASSERT_TRUE(host->Bind("exch", "queue", "key"));
    host->DeleteExchange("exch");

    EXPECT_TRUE(host->ExchangeBindings("exch").empty());
    RestartHost();
    EXPECT_FALSE(host->ExistExchange("exch"));
    EXPECT_FALSE(host->ExistBinding("exch", "queue"));
    EXPECT_TRUE(host->ExistQueue("queue"));
}

TEST_F(HostTest, DeletingQueueRemovesItsMessagesAndBindings)
{
    ASSERT_TRUE(host->DeclareExchange("exch", frederick::ExchangeType::DIRECT, true, false, {}));
    ASSERT_TRUE(host->DeclaerQueue("queue", true, false, false, {}));
    ASSERT_TRUE(host->Bind("exch", "queue", "key"));
    ASSERT_TRUE(host->BasicPublish("queue", nullptr, "old-message"));
    host->DeleteQueue("queue");

    EXPECT_FALSE(host->ExistQueue("queue"));
    EXPECT_EQ(host->BasicConsume("queue"), nullptr);
    EXPECT_FALSE(host->ExistBinding("exch", "queue"));
    RestartHost();
    ASSERT_TRUE(host->DeclaerQueue("queue", true, false, false, {}));
    EXPECT_EQ(host->BasicConsume("queue"), nullptr);
    EXPECT_FALSE(host->ExistBinding("exch", "queue"));
}

TEST_F(HostTest, ClearRemovesStateAcrossRestart)
{
    ASSERT_TRUE(host->DeclareExchange("exch", frederick::ExchangeType::DIRECT, true, false, {}));
    ASSERT_TRUE(host->DeclaerQueue("queue", true, false, false, {}));
    ASSERT_TRUE(host->Bind("exch", "queue", "key"));
    ASSERT_TRUE(host->BasicPublish("queue", nullptr, "old-message"));
    host->Clear();

    EXPECT_EQ(host->SelectExchange("exch"), nullptr);
    EXPECT_TRUE(host->AllQueues().empty());
    EXPECT_TRUE(host->ExchangeBindings("exch").empty());
    EXPECT_EQ(host->BasicConsume("queue"), nullptr);
    RestartHost();
    EXPECT_FALSE(host->ExistExchange("exch"));
    EXPECT_TRUE(host->AllQueues().empty());
    EXPECT_FALSE(host->ExistBinding("exch", "queue"));
    ASSERT_TRUE(host->DeclaerQueue("queue", true, false, false, {}));
    EXPECT_EQ(host->BasicConsume("queue"), nullptr);
}

int main(int argc, char *argv[])
{
    testing::InitGoogleTest(&argc, argv);
    // testing::AddGlobalTestEnvironment(new HostTest);
    // RUN_ALL_TESTS();
    // return 0;
    return RUN_ALL_TESTS();
}
