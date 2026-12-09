#include "../mqserver/consumer.hpp"
#include <gtest/gtest.h>
#include <memory>
#include <iostream>

using ConsumerCallBack = std::function<void(const std::string, const frederick::BasicProperties *bp, const std::string)>;



class ConsumerTest : public testing::Environment
{
public:
    virtual void SetUp(void) override
    {
        
    }
    virtual void TearDown(void) override
    {
    }
};

int main(int argc, char *argv[])
{
    testing::InitGoogleTest(&argc, argv);
    testing::AddGlobalTestEnvironment(new ConsumerTest);
    RUN_ALL_TESTS();
    return 0;
}