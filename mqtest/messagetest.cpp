#include "../mqserver/message.hpp"

#include <filesystem>
#include <fstream>
#include <gtest/gtest.h>

class QueueMessageTest : public testing::Test
{
protected:
    const std::filesystem::path dir =
        std::filesystem::temp_directory_path() / ("mq-message-test-" + UUIDHelper::uuid());
    const std::string queue{"testqueue1"};

    void TearDown() override
    {
        std::filesystem::remove_all(dir);
    }
};

TEST_F(QueueMessageTest, RecoversDurableMessagesAfterRestart)
{
    {
        MessageManager manager(dir.string());
        ASSERT_TRUE(manager.InitQueueMessage(queue));
        ASSERT_TRUE(manager.Insert(queue, nullptr, "Hello", true));
        ASSERT_TRUE(manager.Insert(queue, nullptr, "Transient", false));
        ASSERT_TRUE(manager.Insert(queue, nullptr, "Frederick", true));
        EXPECT_EQ(manager.getable_count(queue), 3u);
    }

    {
        MessageManager recovered(dir.string());
        ASSERT_TRUE(recovered.InitQueueMessage(queue));
        ASSERT_EQ(recovered.getable_count(queue), 2u);
        auto first = recovered.Front(queue);
        ASSERT_NE(first, nullptr);
        EXPECT_EQ(first->payload().body(), "Hello");
        recovered.Ack(queue, first->payload().properties().id());
        EXPECT_EQ(recovered.durable_count(queue), 1u);

        auto second = recovered.Front(queue);
        ASSERT_NE(second, nullptr);
        EXPECT_EQ(second->payload().body(), "Frederick");
        EXPECT_EQ(recovered.Front(queue), nullptr);
    }

    MessageManager recovered(dir.string());
    ASSERT_TRUE(recovered.InitQueueMessage(queue));
    ASSERT_EQ(recovered.getable_count(queue), 1u);
    auto remaining = recovered.Front(queue);
    ASSERT_NE(remaining, nullptr);
    EXPECT_EQ(remaining->payload().body(), "Frederick");
}

TEST_F(QueueMessageTest, RejectsTruncatedFileWithoutPublishingQueue)
{
    const auto file = dir / (queue + DATAFILE_SUBFIX);
    {
        MessageManager manager(dir.string());
        ASSERT_TRUE(manager.InitQueueMessage(queue));
        ASSERT_TRUE(manager.Insert(queue, nullptr, "Hello", true));
    }
    const auto good_size = std::filesystem::file_size(file);
    {
        std::ofstream out(file, std::ios::binary | std::ios::app);
        out.put('\0');
        out.close();
        ASSERT_TRUE(out);
    }

    MessageManager recovered(dir.string());
    EXPECT_FALSE(recovered.InitQueueMessage(queue));
    EXPECT_EQ(recovered.getable_count(queue), 0u);
    EXPECT_EQ(std::filesystem::file_size(file), good_size + 1);

    std::filesystem::resize_file(file, good_size);
    ASSERT_TRUE(recovered.InitQueueMessage(queue));
    EXPECT_EQ(recovered.getable_count(queue), 1u);
}

int main(int argc, char * argv[])
{
    testing::InitGoogleTest(&argc, argv);
    return RUN_ALL_TESTS();
}
