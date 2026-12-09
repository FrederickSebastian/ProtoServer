#ifndef _CONNECTION_HPP_
#define _CONNECTION_HPP_

#include "channel.hpp"

class Connection
{
private:
    muduo::net::TcpConnectionPtr _conn;
    ProtobufCodecPtr _codec;
    ConsumerManager::csm_man _consumer_man;
    VirtualHost::vir_host_ptr _host;
    ThreadPool::thr_pol_ptr _pool;
    ChannelManager::chan_man_ptr _channels;

public:
    using conn_ptr = std::shared_ptr<Connection>;

    Connection(const VirtualHost::vir_host_ptr &host,
               const ConsumerManager::csm_man &cmp,
               const ProtobufCodecPtr &codec,
               const muduo::net::TcpConnectionPtr &conn,
               const ThreadPool::thr_pol_ptr &pool) : _conn(conn),
                                                      _codec(codec),
                                                      _consumer_man(cmp),
                                                      _host(host),
                                                      _pool(pool),
                                                      _channels(std::make_shared<ChannelManager>())
    {

    }
    ~Connection() = default;

    void OpenChannel(const openChannelRequestPtr & request)
    {
        bool ret{_channels->OpenChannel(request->cid(), _host, _consumer_man, _codec, _conn, _pool)};
        if (ret == false)
        {
            LOG(LogLevel::INFO) << "Channel id has exists. Open Channel failed.";
            basicResponse(false, request->rid(), request->cid());
            return ;
        }

        LOG(LogLevel::INFO) << "Channel: " << request->cid() << " created.";
        basicResponse(true, request->rid(), request->cid());
        return ;
    }

    void CloseChannel(const closeChannelRequestPtr & request)
    {
        _channels->CloseChannel(request->cid());
        basicResponse(true, request->rid(), request->cid());
    }

    Channel::_chn_ptr GetChanel(const std::string & cid)
    {
        return _channels->GetChannel(cid);
    }

private:
    void basicResponse(bool ok, const std::string & rid, const std::string & cid)
    {
        basicCommonResponse response;
        response.set_cid(cid);
        response.set_rid(rid);
        response.set_ok(ok);
        _codec->send(_conn, response);
    }
};

class ConnectionManager
{
private:
    std::mutex _mutex;
    std::unordered_map<muduo::net::TcpConnectionPtr, Connection::conn_ptr> _conns;

public:
    using conn_man = std::shared_ptr<ConnectionManager>;

    ConnectionManager() = default;
    ~ConnectionManager() = default;

    void NewConnection(const VirtualHost::vir_host_ptr &host,
                        const ConsumerManager::csm_man &cmp,
                        const ProtobufCodecPtr &codec,
                        const muduo::net::TcpConnectionPtr &conn,
                        const ThreadPool::thr_pol_ptr &pool) 
    {
        std::unique_lock<std::mutex> lock(_mutex);
        auto it{_conns.find(conn)};
        if (it != _conns.end())
        {
            return ;
        }

        Connection::conn_ptr temp{std::make_shared<Connection>(host, cmp, codec, conn, pool)};
        _conns.insert({conn, temp});
        return ;
    }

    void DeleteConnecion(const muduo::net::TcpConnectionPtr conn)
    {
        std::unique_lock<std::mutex> lock(_mutex);
        _conns.erase(conn);
    }

    Connection::conn_ptr GetConnection(const muduo::net::TcpConnectionPtr conn)
    {
        std::unique_lock<std::mutex> lock(_mutex);
        auto it = _conns.find(conn);
        if (it == _conns.end())
        {
            return Connection::conn_ptr();
        }
        return it->second;
    }
};

#endif