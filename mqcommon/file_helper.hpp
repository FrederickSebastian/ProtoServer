#ifndef _FILE_HELPER_HPP_
#define _FILE_HELPER_HPP_

#include <string>
#include <filesystem>
#include <fstream>
#include "Log.hpp"

using LogModule::LogLevel;

//返回值约定: 返回true标识成功, false标识失败
// 不包含异常情况

class FileHelper
{
private:
    std::string _filename;

public:
    FileHelper(const std::string & fname) : _filename(fname)
    {

    }

    ~FileHelper()
    {

    }

    bool Exists(void)
    {
        if (std::filesystem::exists(_filename))
            return true;
        return false;
    }

    bool Read(std::string & buf, size_t offset, size_t len)  // 需要保证buf的空间已经准备好
    {
        std::ifstream ifs(_filename, std::ios::binary | std::ios::in);
        if (ifs.is_open() != true)
        {
            LOG(LogLevel::FATAL) << "File: " << _filename << " can not open.";
            return false;
        }

        ifs.seekg(offset, std::ios::beg);  // 第二个参数表示
        // 以文件开头为基准进行偏移
        // seekg移动读位置, seekp移动写位置
        buf.resize(len);
        ifs.read(buf.data(), len);
        if (ifs.good() != true)
        {
            LOG(LogLevel::ERROR) << "File: " << _filename << " read fail.";
            return false;
        }

        ifs.close();
        return true;
    }

    bool Read(std::string & buf)
    {
        size_t fsize{std::filesystem::file_size(_filename)};
        buf.resize(fsize);
        bool ret{Read(buf, 0, fsize)};
        return ret;
    }

    bool ReadOnByte(char * body, size_t offset, size_t len)
    {
        std::ifstream ifs(_filename, std::ios::binary | std::ios::in);
        if (ifs.is_open() == false)
        {
            LOG(LogLevel::ERROR) << "Open file: " << _filename << " failed.";
            return false;
        }
        // 2. 跳转文件读写位置
        ifs.seekg(offset, std::ios::beg);
        // 3. 读取文件数据
        ifs.read(body, len);
        if (ifs.good() == false)
        {
            LOG(LogLevel::ERROR) << "Read from file: " << _filename << " failed.";
            ifs.close();
            return false;
        }
        // 4. 关闭文件
        ifs.close();
        return true;
    }

    bool Write(std::string & buf, size_t offset, size_t len)
    {
        std::fstream fs(_filename, std::ios::binary | std::ios::in | std::ios::out);
        if (fs.is_open() != true)
        {
            LOG(LogLevel::FATAL) << "File: " << _filename << " can not open.";
            return false;
        }
        buf.resize(len);
        fs.seekp(offset, std::ios::beg);
        fs.write(buf.data(), len);
        if (fs.good() != true)
        {
            LOG(LogLevel::ERROR) << "File: " << _filename << " write fail.";
            return false;
        }
        fs.close();
        return !fs.fail();
    }

    bool WriteOnByte(const char * body, size_t offset, size_t len)
    {
        // 按字节与类型强转强制写入
        // 有不安全行为
        // 1. 打开文件
        std::fstream fs(_filename, std::ios::binary | std::ios::in | std::ios::out);
        if (fs.is_open() == false)
        {
            LOG(LogLevel::ERROR) << "File open failed: " << _filename << ".";
            return false;
        }
        // 2. 跳转到文件指定位置
        fs.seekp(offset, std::ios::beg);
        // 3. 写入数据
        fs.write(body, len);
        if (fs.good() == false)
        {
            LOG(LogLevel::ERROR) << "Write on byte to file: " << _filename << " failed.";
            fs.close();
            return false;
        }
        fs.close();
        return !fs.fail();
    }

    bool Write(std::string & buf)
    {
        auto bufsize{buf.size()};
        bool ret{Write(buf, 0, bufsize)};
        return ret;
    }
    
    bool Size(size_t & size)
    {
        std::error_code error;
        auto file_size = std::filesystem::file_size(_filename, error);
        if (error)
        {
            LOG(LogLevel::ERROR) << "Get file size error: " << error.message();
            return false;
        }
        size = file_size;
        return true;
    }

    static std::string ParentDir(const std::string & fname)
    {
        auto pathname{std::filesystem::absolute(std::filesystem::path{fname})};
        auto parent{pathname.parent_path()};
        auto ret{parent.string()};
        return ret;
    }

    static bool CreateFile(const std::string & fname)
    {
        std::fstream ofs(fname, std::ios::binary | std::ios::out);
        if (ofs.is_open() == false)
        {
            LOG(LogLevel::ERROR) << "Create file: " << fname << " fail.";
            return false;
        }
        ofs.close();
        return !ofs.fail();
    }

    static bool RemoveFile(const std::string & fname)
    {
        std::filesystem::path pathname{fname};
        auto ret{std::filesystem::remove(pathname)};
        if (ret != true)
        {
            LOG(LogLevel::ERROR) << "Remove file: " << fname << " fail.";
            return false;
        }
        return true;
    }

    static bool CreateDir(const std::string & pathname)
    {
        std::filesystem::path pname(pathname);
        if (std::filesystem::exists(pname))
            return true;
        if (std::filesystem::create_directories(pname) != true)
        {
            LOG(LogLevel::ERROR) << "Create dir: " << pathname << " fail.";
            return false;
        }
        return true;
    }

    static bool RemoveDir(const std::string & pathname)
    {
        std::filesystem::path pname(pathname);
        if (std::filesystem::remove_all(pname) == 0)
        {
            LOG(LogLevel::ERROR) << "Delete dir: " << pathname << " fail.";
            return false;
        }
        return true;
    }
    
    static bool RenameFile(const std::string & oriname, const std::string & newname)
    {
        namespace fs = std::filesystem;
        try
        {
            fs::rename(oriname, newname);
        }
        catch (const fs::filesystem_error &e)
        {
            std::cerr << e.what() << '\n';
            return false;
        }
        return true;
    }
};

#endif
