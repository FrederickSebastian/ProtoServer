// 测试套件的使用
#include <iostream>
#include <gtest/gtest.h>
#include <unordered_map>
#include <string>

class Env1 : public testing::Test
{
public:
    std::unordered_map<std::string, std::string> dict;

public:
    static void SetUpTestCase()
    {
        std::cout << "环境1 第一个TEST 之前调用\n";
    }
    static void TearDownTestCase()
    {
        std::cout << "环境1 最后一个TEST 之后调用\n";
    }
};

TEST_F(Env1, kit_ins_test)
{
    std::cout << "-----环境1,中间insert 测试\n";
    dict.insert(std::make_pair("Hello", "你好"));
    dict.insert(std::make_pair("Ciallo", "拆喽"));
    auto it{dict.find("Ciallo")};
    ASSERT_NE(it, dict.end());
}

TEST_F(Env1, size_test)
{
    std::cout << "----环境1,中间size 测试\n";
    int size{static_cast<int>(dict.size())};
    ASSERT_GT(size, 0);
}

int main(int argc, char *argv[])
{
    testing::InitGoogleTest(&argc, argv);
    return RUN_ALL_TESTS();
}