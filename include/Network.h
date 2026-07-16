#pragma once
#include <unordered_map>
#include <queue>
#include <mutex>
#include <condition_variable>
#include <memory>
#include "Message.h"


class Network {
public:
    void addNode(int id);
    void send(const Message& msg);
    bool receive(int nodeId, Message& out, int timeoutMs);

    void setCrashed(int id, bool crashed);
    bool isCrashed(int id);
    void setPartitioned(int id, bool partitioned);

private:
    struct Mailbox {
        std::queue<Message> q;
        std::mutex m;
        std::condition_variable cv;
    };

    std::mutex mapMutex; // guards all maps below
    std::unordered_map<int, std::unique_ptr<Mailbox>> mailboxes;
    std::unordered_map<int, bool> crashed;
    std::unordered_map<int, bool> partitioned;
};
