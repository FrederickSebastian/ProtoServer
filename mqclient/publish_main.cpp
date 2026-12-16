#include "async_worker.hpp"
#include "connection.hpp"
#include "../mqcommon/uuid_helper.hpp"
#include <cstdio>
#include <memory>

using frederick::BasicProperties;

int main(void)
{
    auto asyn{std::make_shared<AsyncWorker>()};
    auto conn{std::make_shared<Connection>("127.0.0.1", 9088, asyn)};
    auto channel{conn->OpenChannel()};

    google::protobuf::Map<std::string, std::string> tmp_map;
    channel->DeclareExchange("exchange1", frederick::ExchangeType::TOPIC, true, false, tmp_map);
    //  2. 声明一个队列queue1
    channel->declareQueue("queue1", true, false, false, tmp_map);
    //  3. 声明一个队列queue2
    channel->declareQueue("queue2", true, false, false, tmp_map);
    //  4. 绑定queue1-exchange1，且binding_key设置为queue1
    channel->QueueBind("exchange1", "queue1", "music.classic");
    //  5. 绑定queue2-exchange1，且binding_key设置为news.music.#
    channel->QueueBind("exchange1", "queue2", "music.pop");
    std::cout << "wait" << std::endl;
    getchar();
    for (int i{}; i < 5; ++i)
    {
        BasicProperties bp;
        bp.set_id(UUIDHelper::uuid());
        bp.set_delivery_mode(frederick::DeliveryMode::DURABLE);
        bp.set_routing_key("music.classic");
        channel->BasicPublish("exchange1", &bp, "Hello");
        // 测试无消费者时是否会积压消息
        channel->BasicPublish("exchange2", &bp, "test2");
    }

    conn->CloseChannel(channel);
    return 0;
}

/*
#include "connection.hpp"
#include "manual_test.hpp"
#include <string_view>

namespace
{
using namespace manual_test;

void Publish(Channel& channel, const Publication& publication)
{
    frederick::BasicProperties properties;
    properties.set_id(UUIDHelper::uuid());
    properties.set_delivery_mode(publication.mode);
    properties.set_routing_key(publication.key);
    std::cout << "[SEND] " << publication.body << " exchange=" << publication.exchange
              << " key=" << publication.key << " id=" << properties.id() << std::endl;
    channel.BasicPublish(publication.exchange, &properties, publication.body);
}
}

int main(int argc, char** argv) try
{
    using namespace manual_test;
    if (argc != 1)
    {
        std::cout << "Usage: " << argv[0] << '\n'
                  << "Start the server and wait for consume_main to print READY before publishing.\n";
        return argc == 2 && std::string_view(argv[1]) == "--help" ? 0 : 2;
    }

    std::cout << "[CONNECT] 127.0.0.1:" << port << std::endl;
    auto worker = std::make_shared<AsyncWorker>();
    Connection connection("127.0.0.1", port, worker);
    auto channel = connection.OpenChannel();
    Require(static_cast<bool>(channel), "open publisher channel");

    google::protobuf::Map<std::string, std::string> args;
    Require(channel->declareQueue(manual_queue, true, false, false, args), "declare durable queue");
    Require(channel->declareQueue(auto_queue, false, false, false, args), "declare transient queue");
    Require(channel->DeclareExchange(direct_exchange, frederick::DIRECT, true, false, args), "declare direct exchange");
    Require(channel->DeclareExchange(topic_exchange, frederick::TOPIC, false, false, args), "declare topic exchange");
    Require(channel->DeclareExchange(fanout_exchange, frederick::FANOUT, false, false, args), "declare fanout exchange");
    Require(channel->QueueBind(direct_exchange, manual_queue, direct_key), "bind exact direct key");
    Require(channel->QueueBind(topic_exchange, auto_queue, topic_binding), "bind topic wildcard");
    Require(channel->QueueBind(fanout_exchange, manual_queue, "ignored"), "bind durable queue to fanout");
    Require(channel->QueueBind(fanout_exchange, auto_queue, "ignored"), "bind transient queue to fanout");

    for (const auto& publication : publications)
        Publish(*channel, publication);

    channel->QueueUnBind(direct_exchange, manual_queue);
    Publish(*channel, after_unbind);
    Publish(*channel, end_of_batch);

    // Keep this channel open until the server's worker has finished delivery.
    std::cout << "After consume_main prints its result and exits, press Enter to clean up." << std::endl;
    std::string input;
    if (!std::getline(std::cin, input))
        throw std::runtime_error("cleanup needs confirmation after the consumer exits");

    channel->QueueUnBind(topic_exchange, auto_queue);
    channel->QueueUnBind(fanout_exchange, manual_queue);
    channel->QueueUnBind(fanout_exchange, auto_queue);
    channel->DeleteExchange(direct_exchange);
    channel->DeleteExchange(topic_exchange);
    channel->DeleteExchange(fanout_exchange);
    Require(!channel->QueueBind(direct_exchange, manual_queue, direct_key), "deleted exchange rejects binding");

    for (const auto* queue : {manual_queue, auto_queue})
    {
        channel->DeleteQueue(queue);
        Require(!channel->BasicSubscribe("deleted_queue_check", queue, true,
                                        [](const auto&, const auto&, const auto&) {}),
                std::string("deleted queue rejects subscription: ") + queue);
    }
    Require(connection.CloseChannel(channel), "close publisher channel");
    return 0;
}
catch (const std::exception& error)
{
    std::cerr << "[FAIL] publisher: " << error.what() << '\n';
    return 1;
}

*/

