#include "../mqserver/channel.hpp"

#include <gtest/gtest.h>
#include <muduo/net/EventLoop.h>
#include <sys/socket.h>
#include <unistd.h>

#include <cerrno>
#include <cstdlib>
#include <filesystem>
#include <vector>

class ChannelTest : public testing::Test
{
protected:
    std::filesystem::path directory;
    VirtualHost::vir_host_ptr host;
    ConsumerManager::csm_man consumers;
    ThreadPool::thr_pol_ptr pool;
    muduo::net::EventLoop loop;
    muduo::net::TcpConnectionPtr connection;
    ProtobufCodecPtr codec;
    ChannelManager channels;
    Channel::_chn_ptr channel;

    void SetUp() override
    {
        std::string pattern =
            (std::filesystem::temp_directory_path() / "protoserver-channel-XXXXXX").string();
        const char *path = mkdtemp(pattern.data());
        ASSERT_NE(path, nullptr);
        directory = path;

        host = CreateHost();
        consumers = std::make_shared<ConsumerManager>();
        pool = std::make_shared<ThreadPool>(1);
        codec = std::make_shared<ProtobufCodec>(
            [this](const muduo::net::TcpConnectionPtr &, const MessagePtr &message, muduo::Timestamp)
            { responses.push_back(message); },
            [](const muduo::net::TcpConnectionPtr &, muduo::net::Buffer *,
               muduo::Timestamp, ProtobufCodec::ErrorCode error)
            { ADD_FAILURE() << ProtobufCodec::errorCodeToString(error); });

        int sockets[2];
        ASSERT_EQ(socketpair(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0, sockets), 0);
        peer = sockets[1];
        connection = std::make_shared<muduo::net::TcpConnection>(
            &loop, "channel-test", sockets[0], muduo::net::InetAddress(), muduo::net::InetAddress());
        connection->setConnectionCallback(muduo::net::defaultConnectionCallback);
        connection->connectEstablished();

        ASSERT_TRUE(channels.OpenChannel("channel", host, consumers, codec, connection, pool));
        channel = channels.GetChannel("channel");
        ASSERT_NE(channel, nullptr);
    }

    void TearDown() override
    {
        if (pool)
            pool->Stop();
        if (connection)
            FlushSends();
        channels.CloseChannel("channel");
        channel.reset();
        if (connection)
        {
            connection->connectDestroyed();
            connection.reset();
        }
        if (peer >= 0)
            close(peer);
        host.reset();
        if (!directory.empty())
        {
            std::error_code error;
            std::filesystem::remove_all(directory, error);
            EXPECT_FALSE(error) << error.message();
        }
    }

    VirtualHost::vir_host_ptr CreateHost() const
    {
        return std::make_shared<VirtualHost>("channel-test", (directory / "data").string(),
                                             (directory / "dbfile").string());
    }

    template <typename Request>
    std::shared_ptr<Request> NewRequest()
    {
        auto request = std::make_shared<Request>();
        request->set_rid(std::to_string(++requestCount));
        request->set_cid("channel");
        return request;
    }

    std::vector<MessagePtr> ReadResponses()
    {
        muduo::net::Buffer input;
        char data[4096];
        while (true)
        {
            const auto count = recv(peer, data, sizeof(data), 0);
            if (count > 0)
            {
                input.append(data, count);
                continue;
            }
            if (count < 0 && errno == EINTR)
                continue;
            EXPECT_TRUE(count < 0 && (errno == EAGAIN || errno == EWOULDBLOCK));
            break;
        }

        responses.clear();
        codec->onMessage(connection, &input, muduo::Timestamp::now());
        EXPECT_EQ(input.readableBytes(), 0u);
        return std::move(responses);
    }

    template <typename Request>
    void ExpectReply(const Request &request, bool ok)
    {
        const auto messages = ReadResponses();
        ASSERT_EQ(messages.size(), 1u);
        ExpectReplyMessage(messages.front(), request, ok);
    }

    template <typename Request>
    void ExpectReplyMessage(const MessagePtr &message, const Request &request, bool ok)
    {
        const auto reply = std::dynamic_pointer_cast<basicCommonResponse>(message);
        ASSERT_NE(reply, nullptr);
        EXPECT_EQ(reply->rid(), request.rid());
        EXPECT_EQ(reply->cid(), request.cid());
        EXPECT_EQ(reply->ok(), ok);
    }

    void DeclareQueue(const std::string &name)
    {
        auto request = NewRequest<declareQueueRequest>();
        request->set_queue_name(name);
        request->set_durable(true);
        request->set_exclusive(true);
        request->set_auto_delete(true);
        (*request->mutable_args())["test-key"] = "test-value";
        channel->DeclareQueue(request);
        ExpectReply(*request, true);
    }

    void Subscribe(const std::string &queue, bool autoAck = false)
    {
        auto request = NewRequest<basicConsumeRequest>();
        request->set_queue_name(queue);
        request->set_consumer_tag("consumer");
        request->set_auto_ack(autoAck);
        channel->BasicSubscribe(request);
        ExpectReply(*request, true);
    }

    void WaitForPublish()
    {
        // The single worker finishes the publish task before this marker.
        pool->push([] {}).get();
        FlushSends();
    }

private:
    int peer = -1;
    int requestCount = 0;
    std::vector<MessagePtr> responses;

    void FlushSends()
    {
        // Let Muduo execute sends queued by the worker on the connection's loop.
        loop.runAfter(0, [this] { loop.quit(); });
        loop.loop();
    }
};

TEST_F(ChannelTest, OpensLooksUpAndClosesChannels)
{
    EXPECT_EQ(channels.GetChannel("missing"), nullptr);
    EXPECT_FALSE(channels.OpenChannel("channel", host, consumers, codec, connection, pool));
    EXPECT_EQ(channels.GetChannel("channel"), channel);
    EXPECT_TRUE(channels.OpenChannel("other", host, consumers, codec, connection, pool));
    EXPECT_NE(channels.GetChannel("other"), nullptr);
    EXPECT_NE(channels.GetChannel("other"), channel);
    channels.CloseChannel("channel");
    EXPECT_EQ(channels.GetChannel("channel"), nullptr);
    EXPECT_NE(channels.GetChannel("other"), nullptr);
    EXPECT_NO_THROW(channels.CloseChannel("channel"));
    EXPECT_TRUE(channels.OpenChannel("channel", host, consumers, codec, connection, pool));
    EXPECT_NE(channels.GetChannel("channel"), channel);
    channels.CloseChannel("other");
    EXPECT_EQ(channels.GetChannel("other"), nullptr);
}

TEST_F(ChannelTest, DeclaresAndDeletesExchange)
{
    auto declare = NewRequest<declareExchangeRequest>();
    declare->set_exchange_name("exchange");
    declare->set_exchange_type(ExchangeType::TOPIC);
    declare->set_durable(true);
    declare->set_auto_delete(true);
    (*declare->mutable_args())["test-key"] = "test-value";
    channel->DeclareExchange(declare);
    ExpectReply(*declare, true);

    const auto exchange = host->SelectExchange("exchange");
    ASSERT_NE(exchange, nullptr);
    EXPECT_EQ(exchange->_type, ExchangeType::TOPIC);
    EXPECT_TRUE(exchange->_durable);
    EXPECT_TRUE(exchange->_auto_delete);
    ASSERT_EQ(exchange->_other_args.count("test-key"), 1u);
    EXPECT_EQ(exchange->_other_args.at("test-key"), "test-value");

    auto remove = NewRequest<deleteExchangeRequest>();
    remove->set_exchange_name("exchange");
    channel->DeleteExchange(remove);
    ExpectReply(*remove, true);
    EXPECT_FALSE(host->ExistExchange("exchange"));
}

TEST_F(ChannelTest, DeclaresAndDeletesQueue)
{
    DeclareQueue("queue");
    const auto queues = host->AllQueues();
    ASSERT_EQ(queues.count("queue"), 1u);
    const auto &queue = queues.at("queue");
    EXPECT_TRUE(queue->_durable);
    EXPECT_TRUE(queue->_exclusive);
    EXPECT_TRUE(queue->_auto_delete);
    ASSERT_EQ(queue->_args.count("test-key"), 1u);
    EXPECT_EQ(queue->_args.at("test-key"), "test-value");
    EXPECT_TRUE(consumers->Empty("queue"));

    auto remove = NewRequest<deleteQueueRequest>();
    remove->set_queue_name("queue");
    channel->DeleteQueue(remove);
    ExpectReply(*remove, true);
    EXPECT_FALSE(host->ExistQueue("queue"));
    EXPECT_EQ(consumers->Create("consumer", "queue", false, {}), nullptr);
}

TEST_F(ChannelTest, BindsAndUnbindsQueue)
{
    ASSERT_TRUE(host->DeclareExchange("exchange", ExchangeType::DIRECT, false, false, {}));
    ASSERT_TRUE(host->DeclaerQueue("queue", false, false, false, {}));

    auto bind = NewRequest<queueBindRequest>();
    bind->set_exchange_name("exchange");
    bind->set_queue_name("queue");
    bind->set_binding_key("news");
    channel->QueueBind(bind);
    ExpectReply(*bind, true);
    const auto bindings = host->ExchangeBindings("exchange");
    ASSERT_EQ(bindings.count("queue"), 1u);
    EXPECT_EQ(bindings.at("queue")->_binding_key, "news");

    auto unbind = NewRequest<queueUnBindRequest>();
    unbind->set_exchange_name("exchange");
    unbind->set_queue_name("queue");
    channel->QueueUnbind(unbind);
    ExpectReply(*unbind, true);
    EXPECT_FALSE(host->ExistBinding("exchange", "queue"));

    bind = NewRequest<queueBindRequest>();
    bind->set_exchange_name("exchange");
    bind->set_queue_name("missing");
    bind->set_binding_key("news");
    channel->QueueBind(bind);
    ExpectReply(*bind, false);
    EXPECT_TRUE(host->ExchangeBindings("exchange").empty());
}

TEST_F(ChannelTest, SubscribesAndUnsubscribes)
{
    auto missing = NewRequest<basicConsumeRequest>();
    missing->set_queue_name("missing");
    missing->set_consumer_tag("consumer");
    channel->BasicSubscribe(missing);
    ExpectReply(*missing, false);

    DeclareQueue("queue");
    Subscribe("queue");
    EXPECT_TRUE(consumers->Exists("consumer", "queue"));

    auto cancel = NewRequest<basicCancelRequest>();
    cancel->set_queue_name("queue");
    cancel->set_consumer_tag("consumer");
    channel->BasicUnsubscribe(cancel);
    ExpectReply(*cancel, true);
    EXPECT_FALSE(consumers->Exists("consumer", "queue"));
}

TEST_F(ChannelTest, ClosingChannelRemovesItsConsumer)
{
    DeclareQueue("queue");
    Subscribe("queue");
    WaitForPublish();
    EXPECT_TRUE(consumers->Exists("consumer", "queue"));

    std::weak_ptr<Channel> closed = channel;
    channel.reset();
    channels.CloseChannel("channel");
    EXPECT_TRUE(closed.expired());
    EXPECT_FALSE(consumers->Exists("consumer", "queue"));
}

TEST_F(ChannelTest, SubscriptionDrainsMoreThanTwoBatchesWithoutAnotherPublish)
{
    constexpr int backlog_size = 97;
    DeclareQueue("queue");
    for (int index = 0; index < backlog_size; ++index)
        ASSERT_TRUE(host->BasicPublish("queue", nullptr, std::to_string(index)));

    Subscribe("queue", true);

    int delivered = 0;
    for (int batch = 0; batch < 4; ++batch)
    {
        WaitForPublish();
        for (const auto &message : ReadResponses())
        {
            const auto delivery = std::dynamic_pointer_cast<basicConsumeResponse>(message);
            ASSERT_NE(delivery, nullptr);
            EXPECT_EQ(delivery->body(), std::to_string(delivered));
            ++delivered;
        }
    }
    EXPECT_EQ(delivered, backlog_size);
    EXPECT_EQ(host->BasicConsume("queue"), nullptr);
}

TEST_F(ChannelTest, PublishesOnlyToMatchingQueueAndAutoAcknowledges)
{
    ASSERT_TRUE(host->DeclareExchange("exchange", ExchangeType::DIRECT, false, false, {}));
    DeclareQueue("matching");
    DeclareQueue("other");
    ASSERT_TRUE(host->Bind("exchange", "matching", "news"));
    ASSERT_TRUE(host->Bind("exchange", "other", "sports"));
    Subscribe("matching", true);

    auto publish = NewRequest<basicPublishRequest>();
    publish->set_exchange_name("exchange");
    publish->set_body("headline");
    auto *properties = publish->mutable_properties();
    properties->set_id("message-id");
    properties->set_delivery_mode(DeliveryMode::DURABLE);
    properties->set_routing_key("news");
    channel->BasicPublish(publish);
    WaitForPublish();

    const auto messages = ReadResponses();
    ASSERT_FALSE(messages.empty());
    ExpectReplyMessage(messages.front(), *publish, true);
    EXPECT_EQ(messages.size(), 2u);
    if (messages.size() == 2)
    {
        const auto delivery = std::dynamic_pointer_cast<basicConsumeResponse>(messages[1]);
        ASSERT_NE(delivery, nullptr);
        EXPECT_EQ(delivery->cid(), "channel");
        EXPECT_EQ(delivery->consumer_tag(), "consumer");
        EXPECT_EQ(delivery->body(), "headline");
        EXPECT_EQ(delivery->properties().id(), "message-id");
        EXPECT_EQ(delivery->properties().delivery_mode(), DeliveryMode::DURABLE);
        EXPECT_EQ(delivery->properties().routing_key(), "news");
    }

    const auto recovered = CreateHost();
    EXPECT_EQ(recovered->BasicConsume("matching"), nullptr);
    EXPECT_EQ(recovered->BasicConsume("other"), nullptr);
}

TEST_F(ChannelTest, PublishingToMissingExchangeSendsOneReply)
{
    auto request = NewRequest<basicPublishRequest>();
    request->set_exchange_name("missing");
    request->set_body("message");
    channel->BasicPublish(request);

    const auto messages = ReadResponses();
    EXPECT_EQ(messages.size(), 1u);
    if (!messages.empty())
    {
        const auto reply = std::dynamic_pointer_cast<basicCommonResponse>(messages.front());
        ASSERT_NE(reply, nullptr);
        EXPECT_EQ(reply->rid(), request->rid());
        EXPECT_EQ(reply->cid(), request->cid());
    }
}

TEST_F(ChannelTest, AcknowledgesOnlyRequestedMessage)
{
    DeclareQueue("queue");
    ASSERT_TRUE(host->BasicPublish("queue", nullptr, "acknowledged"));
    ASSERT_TRUE(host->BasicPublish("queue", nullptr, "unacknowledged"));
    const auto acknowledged = host->BasicConsume("queue");
    const auto unacknowledged = host->BasicConsume("queue");
    ASSERT_NE(acknowledged, nullptr);
    ASSERT_NE(unacknowledged, nullptr);

    auto ack = NewRequest<basicAckRequest>();
    ack->set_queue_name("queue");
    ack->set_message_id(acknowledged->payload().properties().id());
    channel->BasicAck(ack);
    ExpectReply(*ack, true);

    const auto recovered = CreateHost();
    const auto message = recovered->BasicConsume("queue");
    ASSERT_NE(message, nullptr);
    EXPECT_EQ(message->payload().body(), "unacknowledged");
    EXPECT_EQ(message->payload().properties().id(), unacknowledged->payload().properties().id());
    EXPECT_EQ(recovered->BasicConsume("queue"), nullptr);
}

int main(int argc, char *argv[])
{
    testing::InitGoogleTest(&argc, argv);
    return RUN_ALL_TESTS();
}
