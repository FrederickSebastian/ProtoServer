#include "server.hpp"
#include <iostream>
#include <string>
#include <string_view>

int main(int argc, char** argv) try
{
    if (argc > 2 || (argc == 2 && std::string_view(argv[1]) == "--help"))
    {
        std::cout << "Usage: " << argv[0] << " [data-directory]\n"
                  << "Listening port: 9088. Default data directory: manual-test-data\n";
        return argc > 2 ? 2 : 0;
    }

    const std::string data_dir = argc == 2 ? argv[1] : "manual-test-data";
    std::cout << "[SERVER] starting on port 9088, data directory: " << data_dir << std::endl;
    Server server(9088, data_dir);
    server.Start();
    return 0;
}
catch (const std::exception& error)
{
    std::cerr << "[FAIL] server: " << error.what() << '\n';
    return 1;
}
