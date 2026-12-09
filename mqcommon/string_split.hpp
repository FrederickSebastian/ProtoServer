#ifndef _STRING_SPLIT_HPP_
#define _STRING_SPLIT_HPP_
#include "Log.hpp"
#include <string>
#include <iostream>
#include <vector>

class StrSplitHelper
{
private:
public:
    static size_t split(const std::string & str, const std::string & sep, 
        std::vector<std::string> & result)
    {
        size_t pos{0};
        size_t start_idx{0};
        while (start_idx < str.size())
        {
            pos = str.find(sep, start_idx);
            if (pos == std::string::npos)
            {
                result.emplace_back(str.substr(start_idx));
                break;
            }
            if (pos == start_idx)
            {
                start_idx = pos + sep.size();
                continue;
            }
            result.emplace_back(str.substr(start_idx, (pos - start_idx)));
            start_idx = pos + sep.size();
        }
        return result.size();
    }
};

#endif