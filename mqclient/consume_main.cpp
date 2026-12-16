#include "connection.hpp"
#include <iostream>
#include <functional>


using frederick::BasicProperties;

void cb(Channel::channel_ptr& channel, const std::string consumer_tag,
        const BasicProperties & bp, const std::string& body)
{
    std::cout << consumer_tag << "消费了消息：" << body << std::endl;
    channel->BasicAck(bp.id());
}

int main(void)
{
    auto asyn{std::make_shared<AsyncWorker>()};
    auto conn{std::make_shared<Connection>("127.0.0.1", 9088, asyn)};
    auto channel{conn->OpenChannel()};

    google::protobuf::Map<std::string, std::string> tmp_map;

    /*
    # 首次的连通性与重复声明测试
    channel->DeclareExchange("exchange1", frederick::ExchangeType::TOPIC, true, false, tmp_map);
    //  2. 声明一个队列queue1
    channel->declareQueue("queue1", true, false, false, tmp_map);
    //  3. 声明一个队列queue2
    channel->declareQueue("queue2", true, false, false, tmp_map);
    //  4. 绑定queue1-exchange1，且binding_key设置为queue1
    channel->QueueBind("exchange1", "queue1", "music.classic");
    //  5. 绑定queue2-exchange1，且binding_key设置为news.music.#
    channel->QueueBind("exchange1", "queue2", "music.pop");
    */

    channel->QueueBind("exchange1", "queue1", "music.classic");

    auto functor = std::bind(cb, channel, std::placeholders::_1, std::placeholders::_2, std::placeholders::_3);
    channel->BasicSubscribe("consumer1", "queue1", false, functor);
    while (1)
        std::this_thread::sleep_for(std::chrono::seconds(3));
    conn->CloseChannel(channel);

    return 0;
}

/*
#include "connection.hpp"
#include "manual_test.hpp"
#include <chrono>
#include <condition_variable>
#include <map>
#include <mutex>
#include <string_view>

namespace
{
using namespace manual_test;

class DeliveryChecks
{
public:
    DeliveryChecks()
    {
        for (const auto& publication : publications)
            Expect(publication);
        Expect(end_of_batch);
    }

    void Record(const std::string& queue, bool manual_ack, const std::string& tag,
                const frederick::BasicProperties& properties, const std::string& body)
    {
        std::lock_guard<std::mutex> lock(_mutex);
        const auto expected = _expected.find({queue, body});
        const bool valid = expected != _expected.end() && !expected->second.received
            && !properties.id().empty() && properties.routing_key() == expected->second.publication->key
            && properties.delivery_mode() == (manual_ack ? expected->second.publication->mode : frederick::UNDURABLE);

        std::cout << (valid ? "[RECV] " : "[FAIL] unexpected, duplicate or invalid delivery: ")
                  << queue << " tag=" << tag << " body=" << body
                  << " key=" << properties.routing_key() << " id=" << properties.id()
                  << " mode=" << frederick::DeliveryMode_Name(properties.delivery_mode())
                  << " ack=" << (manual_ack ? "manual" : "auto") << std::endl;
        if (!valid)
            _failed = true;
        if (expected != _expected.end())
            expected->second.received = true;
        _updated.notify_all();
    }

    void WaitForEnd()
    {
        std::unique_lock<std::mutex> lock(_mutex);
        _updated.wait_for(lock, std::chrono::seconds(5), [this] {
            return _expected.at({manual_queue, end_of_batch.body}).received
                && _expected.at({auto_queue, end_of_batch.body}).received;
        });
    }

    bool Report()
    {
        std::lock_guard<std::mutex> lock(_mutex);
        for (const auto& [key, delivery] : _expected)
        {
            if (!delivery.received)
            {
                std::cerr << "[FAIL] missing delivery: " << key.first << " / " << key.second << '\n';
                _failed = true;
            }
        }
        return !_failed;
    }

private:
    struct ExpectedDelivery
    {
        const Publication* publication;
        bool received = false;
    };

    void Expect(const Publication& publication)
    {
        if (publication.expect_manual)
            _expected.emplace(std::make_pair(manual_queue, publication.body), ExpectedDelivery{&publication});
        if (publication.expect_auto)
            _expected.emplace(std::make_pair(auto_queue, publication.body), ExpectedDelivery{&publication});
    }

    std::mutex _mutex;
    std::condition_variable _updated;
    std::map<std::pair<std::string, std::string>, ExpectedDelivery> _expected;
    bool _failed = false;
};
}

int main(int argc, char** argv) try
{
    using namespace manual_test;
    if (argc != 1)
    {
        std::cout << "Usage: " << argv[0] << '\n'
                  << "Start the server first, then start publish_main after this program prints READY.\n";
        return argc == 2 && std::string_view(argv[1]) == "--help" ? 0 : 2;
    }

    std::cout << "[CONNECT] 127.0.0.1:" << port << std::endl;
    auto checks = std::make_shared<DeliveryChecks>();
    auto worker = std::make_shared<AsyncWorker>();
    Connection connection("127.0.0.1", port, worker);
    auto manual = connection.OpenChannel();
    auto automatic = connection.OpenChannel();
    Require(manual && automatic, "open two consumer channels on one connection");

    google::protobuf::Map<std::string, std::string> args;
    Require(manual->declareQueue(manual_queue, true, false, false, args), "declare durable queue");
    Require(automatic->declareQueue(auto_queue, false, false, false, args), "declare transient queue");

    const auto manual_callback = [checks, channel = std::weak_ptr<Channel>(manual)](
                                     const std::string& tag, const frederick::BasicProperties& properties, const std::string& body) {
        if (auto subscriber = channel.lock())
        {
            std::cout << "[ACK] id=" << properties.id() << std::endl;
            subscriber->BasicAck(properties.id());
            checks->Record(manual_queue, true, tag, properties, body);
        }
    };
    const auto auto_callback = [checks](const std::string& tag, const frederick::BasicProperties& properties,
                                        const std::string& body) {
        checks->Record(auto_queue, false, tag, properties, body);
    };
    Require(manual->BasicSubscribe("manual_ack", manual_queue, false, manual_callback), "subscribe with manual ack");
    Require(automatic->BasicSubscribe("auto_ack", auto_queue, true, auto_callback), "subscribe with auto ack");
    Require(!manual->BasicSubscribe("second_consumer", manual_queue, false, manual_callback),
            "reject second subscription on one channel");

    std::cout << "[READY] Start publish_main now. When it asks to clean up, press Enter here first." << std::endl;
    std::string input;
    const bool confirmed = static_cast<bool>(std::getline(std::cin, input));
    if (confirmed)
        checks->WaitForEnd();

    // Take the summary after cancellation replies and all queued callbacks have run.
    manual->BasicUnsubscribe();
    automatic->BasicUnsubscribe();
    worker->pool.push([] {}).get();
    const bool passed = checks->Report();

    Require(automatic->BasicSubscribe("auto_ack", auto_queue, true, auto_callback), "subscribe again after cancellation");
    Require(connection.CloseChannel(automatic), "close subscribed channel");
    Require(connection.CloseChannel(manual), "close unsubscribed channel");
    Require(confirmed && passed, "all expected deliveries and both end markers received");
    return 0;
}
catch (const std::exception& error)
{
    std::cerr << "[FAIL] consumer: " << error.what() << '\n';
    return 1;
}

*/