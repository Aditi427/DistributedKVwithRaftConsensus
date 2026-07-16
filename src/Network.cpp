#include "Network.h"
#include <chrono>

void Network::addNode(int id) {
    std::lock_guard<std::mutex> lk(mapMutex);
    mailboxes[id] = std::make_unique<Mailbox>();
    crashed[id] = false;
    partitioned[id] = false;
}

void Network::send(const Message& msg) {
    Mailbox* target = nullptr;
    {
        std::lock_guard<std::mutex> lk(mapMutex);
        if (crashed.count(msg.from) && crashed[msg.from]) return;
        if (partitioned.count(msg.from) && partitioned[msg.from]) return;
        auto it = mailboxes.find(msg.to);
        if (it == mailboxes.end()) return;
        if (crashed.count(msg.to) && crashed[msg.to]) return;
        if (partitioned.count(msg.to) && partitioned[msg.to]) return;
        target = it->second.get();
    }
    {
        std::lock_guard<std::mutex> mlk(target->m);
        target->q.push(msg);
    }
    target->cv.notify_one();
}

bool Network::receive(int nodeId, Message& out, int timeoutMs) {
    Mailbox* mb = nullptr;
    {
        std::lock_guard<std::mutex> lk(mapMutex);
        auto it = mailboxes.find(nodeId);
        if (it == mailboxes.end()) return false;
        mb = it->second.get();
    }
    std::unique_lock<std::mutex> ulk(mb->m);
    if (mb->cv.wait_for(ulk, std::chrono::milliseconds(timeoutMs),
                         [&] { return !mb->q.empty(); })) {
        out = mb->q.front();
        mb->q.pop();
        return true;
    }
    return false;
}

void Network::setCrashed(int id, bool c) {
    std::lock_guard<std::mutex> lk(mapMutex);
    crashed[id] = c;
}

bool Network::isCrashed(int id) {
    std::lock_guard<std::mutex> lk(mapMutex);
    return crashed.count(id) ? crashed[id] : false;
}

void Network::setPartitioned(int id, bool p) {
    std::lock_guard<std::mutex> lk(mapMutex);
    partitioned[id] = p;
}
