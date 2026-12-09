#ifndef MQCLIENT_MANUAL_TEST_HPP
#define MQCLIENT_MANUAL_TEST_HPP

#include "../mqcommon/msg.pb.h"
#include <iostream>
#include <stdexcept>
#include <string>

namespace manual_test
{
inline constexpr int port = 9088;
inline constexpr char manual_queue[] = "manual_test_ack";
inline constexpr char auto_queue[] = "manual_test_auto";
inline constexpr char direct_exchange[] = "manual_test_direct";
inline constexpr char fanout_exchange[] = "manual_test_fanout";
inline constexpr char topic_exchange[] = "manual_test_topic";
inline constexpr char direct_key[] = "music.classic";
inline constexpr char topic_binding[] = "news.*";

struct Publication
{
    const char* exchange;
    const char* key;
    const char* body;
    frederick::DeliveryMode mode;
    bool expect_manual;
    bool expect_auto;
};

inline constexpr Publication publications[] = {
    {direct_exchange, direct_key, "direct: durable", frederick::DURABLE, true, false},
    {direct_exchange, direct_key, "direct: transient", frederick::UNDURABLE, true, false},
    {direct_exchange, "music.jazz", "direct: wrong key", frederick::UNDURABLE, false, false},
    {topic_exchange, "news.local", "topic: match", frederick::UNDURABLE, false, true},
    {topic_exchange, "news.local.weather", "topic: extra segment", frederick::UNDURABLE, false, false},
    {topic_exchange, "sports.local", "topic: wrong prefix", frederick::UNDURABLE, false, false},
    {fanout_exchange, "unrelated.key", "fanout: both queues", frederick::DURABLE, true, true},
};
inline constexpr Publication after_unbind{
    direct_exchange, direct_key, "direct: after unbind", frederick::UNDURABLE, false, false};
inline constexpr Publication end_of_batch{
    fanout_exchange, "end", "fanout: end of batch", frederick::UNDURABLE, true, true};

inline void Require(bool success, const std::string& step)
{
    if (!success)
        throw std::runtime_error(step);
    std::cout << "[OK] " << step << std::endl;
}
}

#endif
