#include "../mqserver/binding.hpp"

#include <cstdlib>
#include <filesystem>
#include <gtest/gtest.h>

class bindingtest : public testing::Test
{
protected:
    void SetUp() override
    {
        std::string pattern =
            (std::filesystem::temp_directory_path() / "protoserver-binding-XXXXXX").string();
        const char *directory = mkdtemp(pattern.data());
        ASSERT_NE(directory, nullptr);
        _directory = directory;
        _dbfile = (_directory / "meta.db").string();
        bmp = std::make_shared<BindingManager>(_dbfile);
    }

    void TearDown() override
    {
        bmp.reset();
        if (_directory.empty())
            return;
        std::error_code error;
        std::filesystem::remove_all(_directory, error);
        EXPECT_FALSE(error) << error.message();
    }

    std::filesystem::path _directory;
    std::string _dbfile;
    BindingManager::bind_man_ptr bmp;
};

TEST_F(bindingtest, insert_test)
{
    ASSERT_TRUE(bmp->Bind("Exch1", "Que1", "news.music", true));
    ASSERT_TRUE(bmp->Bind("Exch2", "Que2", "news.sport", true));
    ASSERT_TRUE(bmp->Bind("Exch1", "Que3", "news.local", false));
    ASSERT_TRUE(bmp->Bind("Exch2", "Que2", "news.sport", true));
    ASSERT_EQ(bmp->Size(), 3u);

    bmp.reset();
    BindingManager recovered(_dbfile);
    EXPECT_EQ(recovered.Size(), 2u);
    EXPECT_TRUE(recovered.Exists("Exch1", "Que1"));
    EXPECT_FALSE(recovered.Exists("Exch1", "Que3"));
    auto binding = recovered.GetQueBind("Exch2", "Que2");
    ASSERT_TRUE(binding);
    EXPECT_EQ(binding->_binding_key, "news.sport");
}

TEST_F(bindingtest, unbindtest)
{
    ASSERT_TRUE(bmp->Bind("Exch1", "Que1", "news.music", true));
    ASSERT_TRUE(bmp->Bind("Exch2", "Que2", "news.sport", true));
    ASSERT_TRUE(bmp->UnBind("Exch2", "Que2"));
    EXPECT_FALSE(bmp->UnBind("Exch2", "Que2"));
    EXPECT_FALSE(bmp->UnBind("Missing", "Que2"));
    EXPECT_EQ(bmp->Size(), 1u);

    bmp.reset();
    BindingManager recovered(_dbfile);
    EXPECT_EQ(recovered.Size(), 1u);
    EXPECT_TRUE(recovered.Exists("Exch1", "Que1"));
    EXPECT_FALSE(recovered.Exists("Exch2", "Que2"));
}

TEST_F(bindingtest, removetest)
{
    ASSERT_TRUE(bmp->Bind("Exch1", "Que1", "news.music", true));
    ASSERT_TRUE(bmp->Bind("Exch2", "Que1", "news.music", true));
    ASSERT_TRUE(bmp->Bind("Exch2", "Que2", "news.sport", true));
    ASSERT_TRUE(bmp->RemoveExchBind("Exch2"));
    EXPECT_FALSE(bmp->RemoveExchBind("Exch2"));
    EXPECT_TRUE(bmp->GetExchBind("Exch2").empty());
    EXPECT_EQ(bmp->Size(), 1u);

    bmp.reset();
    BindingManager recovered(_dbfile);
    EXPECT_EQ(recovered.Size(), 1u);
    EXPECT_TRUE(recovered.Exists("Exch1", "Que1"));
    EXPECT_TRUE(recovered.GetExchBind("Exch2").empty());
}

TEST_F(bindingtest, remove_queue_test)
{
    ASSERT_TRUE(bmp->Bind("Exch1", "Que1", "news.music", true));
    ASSERT_TRUE(bmp->Bind("Exch2", "Que1", "news.world", true));
    ASSERT_TRUE(bmp->Bind("Exch3", "Que1", "news.local", false));
    ASSERT_TRUE(bmp->Bind("Exch2", "Que2", "news.sport", true));
    ASSERT_TRUE(bmp->RemoveQueBind("Que1"));
    EXPECT_FALSE(bmp->RemoveQueBind("Que1"));
    EXPECT_FALSE(bmp->Exists("Exch3", "Que1"));
    EXPECT_EQ(bmp->Size(), 1u);

    bmp.reset();
    BindingManager recovered(_dbfile);
    EXPECT_EQ(recovered.Size(), 1u);
    EXPECT_TRUE(recovered.Exists("Exch2", "Que2"));
}

TEST_F(bindingtest, lookup_test)
{
    ASSERT_TRUE(bmp->Bind("Exch1", "Que1", "news.music", true));
    ASSERT_TRUE(bmp->Bind("Exch1", "Que2", "news.sport", true));
    EXPECT_EQ(bmp->GetExchBind("Exch1").size(), 2u);
    EXPECT_TRUE(bmp->GetExchBind("Missing").empty());
    EXPECT_FALSE(bmp->GetQueBind("Missing", "Que1"));
    EXPECT_FALSE(bmp->GetQueBind("Exch1", "Missing"));
    auto binding = bmp->GetQueBind("Exch1", "Que1");
    ASSERT_TRUE(binding);
    EXPECT_EQ(binding->_exchange_name, "Exch1");
    EXPECT_EQ(binding->_msgqueue_name, "Que1");
    EXPECT_EQ(binding->_binding_key, "news.music");
}

TEST_F(bindingtest, clear_test)
{
    ASSERT_TRUE(bmp->Bind("Exch1", "Que1", "news.music", true));
    ASSERT_TRUE(bmp->Bind("Exch2", "Que2", "news.sport", false));
    bmp->Clear();
    EXPECT_EQ(bmp->Size(), 0u);
    EXPECT_FALSE(bmp->Exists("Exch1", "Que1"));
    EXPECT_FALSE(bmp->Exists("Exch2", "Que2"));

    bmp.reset();
    BindingManager recovered(_dbfile);
    EXPECT_EQ(recovered.Size(), 0u);
}

int main(int argc, char *argv[])
{
    testing::InitGoogleTest(&argc, argv);
    return RUN_ALL_TESTS();
}
