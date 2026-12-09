#include "contacts.pb.h"
#include <iostream>
#include <string>

using std::cout;
using std::endl;

int main(void)
{
    contacts::contact conn;
    conn.set_sn(10001);
    conn.set_name("Frederick");
    conn.set_score(100);
    std::string str = conn.SerializeAsString();

    contacts::contact stu;
    bool ret = stu.ParseFromString(str);
    if (ret == false)
    {
        std::cout << "Parse Fail" << std::endl;
        return -1;
    }

    cout << stu.sn() << endl;
    cout << stu.name() << endl;
    cout << stu.score() << endl;

    return 0;
}