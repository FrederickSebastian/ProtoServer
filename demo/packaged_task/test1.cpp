#include <iostream>
#include <future>
#include <thread>

int add(int a, int b)
{
    return a + b;
}

int main(void)
{
    std::packaged_task<int(int, int)> task(add);
    std::future<int> result = task.get_future();

    std::thread t(std::move(task), 10, 20);
    t.detach();

    std::cout << result.get() << std::endl;

    return 0;
}