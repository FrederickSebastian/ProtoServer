#include <iostream>
#include <gtest/gtest.h>

using std::cout;
using std::cin;

int add(int a, int b)
{
    return a + b;
}

TEST(abs_test, test1)
{
    ASSERT_EQ(add(1, 3), 4);
    EXPECT_EQ(add(2, 4), 1);
}

int main(int argc, char * argv[])
{
    testing::InitGoogleTest(&argc, argv);

    return RUN_ALL_TESTS();
}