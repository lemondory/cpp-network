#include <cpp_network/establishment.hpp>
#include <asio.hpp>
#include <algorithm>
#include <atomic>
#include <iostream>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>
#if !defined(_WIN32)
#include <cerrno>
#include <fcntl.h>
#include <sys/resource.h>
#include <unistd.h>
#endif

namespace n = cpp_network;
using asio::ip::tcp;
using namespace std::chrono_literals;
using Clock = n::Connector::Clock;

void require(bool value, const char* message) { if (!value) throw std::runtime_error(message); }
tcp::endpoint loopback() { return {asio::ip::address_v4::loopback(), 0}; }
template<class Predicate> void until(asio::io_context& io, Predicate done) {
    const auto deadline = Clock::now() + 5s;
    while (!done() && Clock::now() < deadline) {
        if (io.stopped()) io.restart();
        io.run_for(1ms);
    }
    require(done(), "completion deadline exceeded");
}
void drain(asio::io_context& io) {
    if (io.stopped()) io.restart();
    io.run(); // 타이머나 취소된 I/O가 남으면 CTest 기한 안에 종료하지 못한다.
}

void validation() {
    asio::io_context io;
    int rejected = 0;
    try { n::Listener bad(io.get_executor(), loopback(), {0}, {[](auto) { return true; }, [](auto) {}}); }
    catch (const std::invalid_argument&) { ++rejected; }
    try { n::Listener bad(io.get_executor(), loopback(), {}, {{}, [](auto) {}}); }
    catch (const std::invalid_argument&) { ++rejected; }
    try { n::Listener bad(io.get_executor(), loopback(), {}, {[](auto) { return true; }, {}}); }
    catch (const std::invalid_argument&) { ++rejected; }
    try { n::Connector bad(io.get_executor(), loopback(), Clock::now(), [](auto) {}); }
    catch (const std::invalid_argument&) { ++rejected; }
    try { n::Connector bad(io.get_executor(), {asio::ip::address_v4::loopback(), 1}, Clock::now(), {}); }
    catch (const std::invalid_argument&) { ++rejected; }
    for (auto [low, high] : {std::pair{0ms, 10ms}, std::pair{20ms, 10ms}}) {
        n::ListenerConfig config;
        config.accept_backoff_min = low;
        config.accept_backoff_max = high;
        try { n::Listener bad(io.get_executor(), loopback(), config, {[](auto) { return true; }, [](auto) {}}); }
        catch (const std::invalid_argument&) { ++rejected; }
    }
    require(rejected == 7, "invalid settings accepted");
    n::Listener listener(io.get_executor(), loopback(), {}, {[](auto) { return true; }, [](auto) {}});
    bool bind_failed = false;
    try { n::Listener duplicate(io.get_executor(), listener.local_endpoint(), {}, {[](auto) { return true; }, [](auto) {}}); }
    catch (const std::system_error&) { bind_failed = true; }
    require(bind_failed, "duplicate bind succeeded");
    listener.close(); drain(io);
}

void exchange() {
    asio::io_context io;
    std::optional<n::SerialSocket> accepted;
    std::optional<n::ConnectResult> result;
    int accepts = 0, completed = 0, closed = 0;
    n::Listener listener(io.get_executor(), loopback(), {}, {
        [&](auto socket) { ++accepts; accepted.emplace(std::move(socket)); return true; },
        [&](auto) { ++closed; }});
    n::Connector connector(io.get_executor(), listener.local_endpoint(), Clock::now() + 5s,
        [&](auto value) { ++completed; result.emplace(std::move(value)); });
    listener.start(); listener.start(); connector.start(); connector.start();
    until(io, [&] { return accepted && result; });
    require(result->status == n::ConnectStatus::connected && !result->error && result->socket,
            "connect did not transfer socket");
    require(result->socket->remote_endpoint() == listener.local_endpoint(), "wrong remote");
    listener.close(); connector.cancel();
    drain(io);
    require(accepts == 1 && completed == 1 && closed == 1, "duplicate completion");
    // Listener/Connector 종료 후에도 전달된 소켓은 호출자가 소유한다.
    const std::string data = "independent ownership";
    asio::write(*result->socket, asio::buffer(data));
    std::string received(data.size(), '\0');
    asio::read(*accepted, asio::buffer(received));
    require(received == data, "establishment shutdown closed handed-off sockets");
}

void refusal() {
    asio::io_context io;
    // 사용 가능한 로컬 포트를 얻은 뒤 리스너를 닫아 접속 거절을 재현한다.
    tcp::acceptor reserved(io, loopback());
    const auto refused_endpoint = reserved.local_endpoint();
    reserved.close();
    int completed = 0;
    std::optional<n::ConnectResult> result;
    n::Connector connector(io.get_executor(), refused_endpoint, Clock::now() + 1h,
        [&](auto value) { ++completed; result.emplace(std::move(value)); });
    connector.start(); drain(io);
    require(completed == 1 && result->status == n::ConnectStatus::io_error && result->error && !result->socket,
            "refused connect did not clean up");
    // 실패 이후 새 시도는 정상적으로 진행할 수 있어야 한다.
    tcp::acceptor retry_listener(io, loopback());
    n::Connector retry(io.get_executor(), retry_listener.local_endpoint(), Clock::now() + 1h,
        [&](auto value) { ++completed; result.emplace(std::move(value)); });
    retry.start(); drain(io);
    require(completed == 2 && result->status == n::ConnectStatus::connected && result->socket,
            "fresh attempt after failure did not connect");
}

void timeout() {
    for (bool already_expired : {true, false}) {
        asio::io_context io;
        tcp::acceptor listener(io, loopback());
        int completed = 0;
        std::optional<n::ConnectResult> result;
        const auto deadline = Clock::now() + (already_expired ? 0ms : 50ms);
        n::Connector connector(io.get_executor(), listener.local_endpoint(), deadline,
            [&](auto value) { ++completed; result.emplace(std::move(value)); });
        connector.start();
        if (!already_expired) {
            require(io.poll_one() == 1, "start was not queued");
            // 커널 접속이 성공해도 완료 처리가 절대 기한 뒤라면 성공으로 전달하지 않는다.
            std::this_thread::sleep_until(deadline);
        }
        drain(io);
        require(completed == 1 && result->status == n::ConnectStatus::timed_out &&
                result->error == asio::error::timed_out && !result->socket, "deadline bypassed");
        connector.cancel(); drain(io);
        require(completed == 1, "late cancel repeated timeout completion");
    }
}

void cancellation() {
    // 시작 전 취소, 예약 후 취소, connect 개시 후 완료 처리 전 취소.
    for (int stage = 0; stage != 3; ++stage) {
        asio::io_context io;
        tcp::acceptor listener(io, loopback());
        int completed = 0;
        std::optional<n::ConnectResult> result;
        n::Connector connector(io.get_executor(), listener.local_endpoint(), Clock::now() + 1h,
            [&](auto value) { ++completed; result.emplace(std::move(value)); });
        if (stage > 0) connector.start();
        if (stage == 2) require(io.poll_one() == 1, "start was not queued");
        connector.cancel(); connector.cancel(); connector.start();
        drain(io);
        require(completed == 1 && result->status == n::ConnectStatus::cancelled &&
                result->error == asio::error::operation_aborted && !result->socket, "cancellation lost");
    }
}

void pause_resume() {
    asio::io_context io;
    int accepts = 0, closed = 0;
    n::Listener* handle = nullptr;
    std::vector<n::SerialSocket> sockets;
    n::Listener listener(io.get_executor(), loopback(), {}, {
        [&](auto socket) {
            sockets.push_back(std::move(socket));
            // 콜백 안에서 요청한 resume이 false 반환 뒤에도 유실되지 않아야 한다.
            if (++accepts == 2) { handle->resume(); handle->resume(); }
            return false;
        }, [&](auto) { ++closed; }});
    handle = &listener;
    listener.start();
    std::vector<tcp::socket> clients;
    for (int i = 0; i < 3; ++i) { clients.emplace_back(io); clients.back().connect(listener.local_endpoint()); }
    until(io, [&] { return accepts == 1; });
    io.restart(); io.poll();
    require(accepts == 1, "accept continued while paused");
    listener.resume();
    until(io, [&] { return accepts == 3; });
    listener.close(); drain(io);
    require(closed == 1, "paused listener did not close");
}

void listener_close() {
    for (bool start : {false, true}) {
        asio::io_context io;
        int accepted = 0, closed = 0;
        n::ListenerResult result{};
        n::Listener listener(io.get_executor(), loopback(), {}, {
            [&](auto) { ++accepted; return true; }, [&](auto value) { ++closed; result = value; }});
        if (start) { listener.start(); io.poll_one(); }
        listener.close(); listener.close(); listener.start(); listener.resume();
        drain(io);
        require(accepted == 0 && closed == 1 && result.reason == n::ListenerCloseReason::local && !result.error,
                "listener close leaked accept or repeated notification");
    }
    // accept 완료가 준비된 상태에서도 공개 close 요청 뒤 새 소켓을 전달하지 않는다.
    asio::io_context io;
    int accepted = 0, closed = 0;
    n::Listener listener(io.get_executor(), loopback(), {}, {
        [&](auto) { ++accepted; return true; }, [&](auto) { ++closed; }});
    listener.start(); io.poll_one();
    tcp::socket client(io); client.connect(listener.local_endpoint());
    listener.close(); drain(io);
    require(accepted == 0 && closed == 1, "socket delivered after close request");
}

void lifetime() {
    for (bool start : {false, true}) {
        asio::io_context io;
        int listener_closed = 0, connected = 0;
        bool cancelled = false;
        auto listener = std::make_unique<n::Listener>(io.get_executor(), loopback(), n::ListenerConfig{},
            n::ListenerCallbacks{[](auto) { return true; }, [&](auto) { ++listener_closed; }});
        auto connector = std::make_unique<n::Connector>(io.get_executor(), listener->local_endpoint(), Clock::now() + 1h,
            [&](auto result) { ++connected; cancelled = result.status == n::ConnectStatus::cancelled && !result.socket; });
        if (start) { connector->start(); io.poll_one(); listener->start(); }
        connector.reset(); listener.reset(); drain(io);
        require(listener_closed == 1 && connected == 1 && cancelled, "destruction lost cancellation");
    }
    // 실행하지 않은 문맥을 파괴해도 핸들러의 소유권 순환을 만들지 않는다(ASan 검사).
    asio::io_context io;
    n::Listener listener(io.get_executor(), loopback(), {}, {[](auto) { return true; }, [](auto) {}});
    n::Connector connector(io.get_executor(), listener.local_endpoint(), Clock::now() + 1h, [](auto) {});
    listener.start(); connector.start();
}

void callback_errors() {
    asio::io_context io;
    int closed = 0, completed = 0;
    n::ListenerResult result{};
    n::Listener listener(io.get_executor(), loopback(), {}, {
        [](auto) -> bool { throw std::runtime_error("accept callback"); },
        [&](auto value) { ++closed; result = value; throw std::runtime_error("close callback"); }});
    n::Connector connector(io.get_executor(), listener.local_endpoint(), Clock::now() + 1h,
        [&](auto) { ++completed; throw std::runtime_error("completion callback"); });
    listener.start(); connector.start(); drain(io);
    require(closed == 1 && completed == 1 && result.reason == n::ListenerCloseReason::callback_error,
            "callback error escaped or did not close listener");
}

void concurrent() {
    asio::io_context io;
    constexpr int count = 48;
    std::atomic<int> completed{0}, closed{0}, active{0};
    std::atomic<bool> invalid{false}, overlap{false};
    std::atomic<int> calls[count]{};
    n::Listener listener(io.get_executor(), loopback(), {}, {
        [&](auto) {
            if (active.fetch_add(1) != 0) overlap = true;
            active.fetch_sub(1);
            return true;
        }, [&](auto) { if (active.load() != 0) overlap = true; ++closed; }});
    std::vector<std::unique_ptr<n::Connector>> connectors;
    for (int i = 0; i != count; ++i) {
        connectors.push_back(std::make_unique<n::Connector>(io.get_executor(), listener.local_endpoint(), Clock::now() + 10s,
            [&, i](auto value) {
                if (++calls[i] != 1 || (value.status != n::ConnectStatus::connected && value.status != n::ConnectStatus::cancelled) ||
                    (value.status == n::ConnectStatus::connected) != value.socket.has_value()) invalid = true;
                ++completed;
            }));
    }
    auto work = asio::make_work_guard(io);
    std::vector<std::jthread> workers;
    for (int i = 0; i < 4; ++i) workers.emplace_back([&] { io.run(); });
    std::vector<std::jthread> callers;
    for (int i = 0; i < 6; ++i) callers.emplace_back([&] {
        listener.start();
        for (int j = 0; j != count; ++j) {
            connectors[j]->start();
            if (j % 2) connectors[j]->cancel();
            listener.resume();
        }
    });
    callers.clear();
    const auto deadline = Clock::now() + 5s;
    while (completed != count && Clock::now() < deadline) std::this_thread::yield();
    for (int i = 0; i < 6; ++i) callers.emplace_back([&] { listener.close(); });
    callers.clear();
    while (closed != 1 && Clock::now() < deadline) std::this_thread::yield();
    work.reset(); io.stop(); workers.clear();
    require(completed == count && closed == 1 && !invalid && !overlap, "concurrent establishment contract failed");
    connectors.clear(); drain(io);
    require(completed == count && closed == 1, "late completion after cancellation");
}

void accept_errors() {
    using A = n::AcceptErrorAction;
    const auto of = [](auto error) { return n::classify_accept_error(asio::error::make_error_code(error)); };
    require(of(asio::error::connection_aborted) == A::retry && of(asio::error::connection_reset) == A::retry &&
            of(asio::error::network_unreachable) == A::retry &&
            n::classify_accept_error(std::make_error_code(std::errc::protocol_error)) == A::retry,
            "single connection failure not retried");
    require(of(asio::error::no_descriptors) == A::back_off && of(asio::error::no_buffer_space) == A::back_off &&
            of(asio::error::no_memory) == A::back_off &&
            n::classify_accept_error(std::make_error_code(std::errc::too_many_files_open_in_system)) == A::back_off,
            "resource exhaustion not backed off");
    require(of(asio::error::bad_descriptor) == A::stop && of(asio::error::not_socket) == A::stop &&
            of(asio::error::invalid_argument) == A::stop && of(asio::error::operation_aborted) == A::stop,
            "unusable listener not stopped");
}

#if !defined(_WIN32)
// 프로세스의 파일 기술자 한도를 낮추고 모두 점유해 accept가 EMFILE로 실패하게 만든다.
class DescriptorExhaustion {
public:
    DescriptorExhaustion() {
        require(getrlimit(RLIMIT_NOFILE, &saved_) == 0, "getrlimit failed");
        rlimit lowered = saved_;
        if (lowered.rlim_cur == RLIM_INFINITY || lowered.rlim_cur > 256) lowered.rlim_cur = 256;
        require(setrlimit(RLIMIT_NOFILE, &lowered) == 0, "setrlimit failed");
        for (;;) {
            const int fd = ::open("/dev/null", O_RDONLY);
            if (fd < 0) { require(errno == EMFILE, "descriptor exhaustion did not reach EMFILE"); break; }
            held_.push_back(fd);
        }
    }
    ~DescriptorExhaustion() { release(); }
    DescriptorExhaustion(const DescriptorExhaustion&) = delete;
    DescriptorExhaustion& operator=(const DescriptorExhaustion&) = delete;
    void release() {
        for (int fd : held_) ::close(fd);
        held_.clear();
        setrlimit(RLIMIT_NOFILE, &saved_);
    }
private:
    rlimit saved_{};
    std::vector<int> held_;
};

void run_for(asio::io_context& io, std::chrono::milliseconds span) {
    const auto until_time = Clock::now() + span;
    while (Clock::now() < until_time) {
        if (io.stopped()) io.restart();
        io.run_for(1ms);
    }
}

void exhaustion() {
    // 회복: EMFILE 동안 간격을 두고 재시도하고, 기술자가 풀리면 새 연결을 받는다.
    // Linux는 실패한 연결을 대기열에 남겨 재시도마다 같은 EMFILE이 나고, macOS는 그 연결을 버린다.
    {
        asio::io_context io;
        int accepted = 0, closed = 0;
        std::vector<tcp::endpoint> peers;
        std::vector<std::pair<std::error_code, n::AcceptErrorAction>> errors;
        n::ListenerConfig config;
        config.accept_backoff_min = 10ms;
        config.accept_backoff_max = 40ms;
        n::Listener listener(io.get_executor(), loopback(), config, {
            [&](auto socket) { ++accepted; peers.push_back(socket.remote_endpoint()); return true; },
            [&](auto) { ++closed; },
            [&](auto error, auto action) { errors.emplace_back(error, action); }});
        listener.start(); io.poll();
        tcp::socket client(io); client.open(tcp::v4());
        {
            DescriptorExhaustion exhausted;
            client.connect(listener.local_endpoint());
            run_for(io, 200ms);
            // 10, 20, 40, 40...ms 간격이면 200ms 동안 수 회에 그친다. 즉시 재시도라면 수천 회가 된다.
            if (errors.empty() || errors.size() > 15)
                throw std::runtime_error("backoff did not pace EMFILE retries: " + std::to_string(errors.size()) +
                                         " errors in 200 ms" + (errors.empty() ? "" : ", first " + errors.front().first.message()));
            for (const auto& [error, action] : errors)
                if (error != asio::error::no_descriptors || action != n::AcceptErrorAction::back_off)
                    throw std::runtime_error("EMFILE not classified as back_off: " + error.message());
            require(accepted == 0 && closed == 0, "listener stopped or accepted during exhaustion");
        }
        tcp::socket second(io); second.connect(listener.local_endpoint());
        const auto second_endpoint = second.local_endpoint();
        until(io, [&] { return std::find(peers.begin(), peers.end(), second_endpoint) != peers.end(); });
        require(closed == 0, "listener closed after recovery");
        listener.close(); drain(io);
        require(closed == 1, "recovered listener did not close");
    }
    // 종료: 긴 재시도 대기 중에도 close가 타이머를 취소하고 한 번만 알린다.
    {
        asio::io_context io;
        int accepted = 0, closed = 0, errors = 0;
        n::ListenerResult result{};
        n::ListenerConfig config;
        config.accept_backoff_min = 1h;
        config.accept_backoff_max = 1h;
        n::Listener listener(io.get_executor(), loopback(), config, {
            [&](auto) { ++accepted; return true; }, [&](auto value) { ++closed; result = value; },
            [&](auto, auto) { ++errors; }});
        listener.start(); io.poll();
        tcp::socket client(io); client.open(tcp::v4());
        DescriptorExhaustion exhausted;
        client.connect(listener.local_endpoint());
        until(io, [&] { return errors == 1; });
        const auto started = Clock::now();
        listener.close(); drain(io);
        require(Clock::now() - started < 2s, "close waited for backoff timer");
        require(accepted == 0 && closed == 1 && errors == 1 && result.reason == n::ListenerCloseReason::local,
                "close during backoff lost or repeated notification");
    }
    // 오류 통지 콜백 예외는 callback_error로 종료한다.
    {
        asio::io_context io;
        int closed = 0;
        n::ListenerResult result{};
        n::Listener listener(io.get_executor(), loopback(), {}, {
            [](auto) { return true; }, [&](auto value) { ++closed; result = value; },
            [](auto, auto) { throw std::runtime_error("accept error callback"); }});
        listener.start(); io.poll();
        tcp::socket client(io); client.open(tcp::v4());
        DescriptorExhaustion exhausted;
        client.connect(listener.local_endpoint());
        until(io, [&] { return closed == 1; });
        drain(io);
        require(closed == 1 && result.reason == n::ListenerCloseReason::callback_error,
                "accept error callback exception not reported");
    }
}
#endif

int main(int argc, char** argv) {
    try {
        const std::string name = argc == 2 ? argv[1] : "";
        if (name == "validation") validation();
        else if (name == "exchange") exchange();
        else if (name == "refusal") refusal();
        else if (name == "timeout") timeout();
        else if (name == "cancel") cancellation();
        else if (name == "pause") pause_resume();
        else if (name == "close") listener_close();
        else if (name == "lifetime") lifetime();
        else if (name == "callbacks") callback_errors();
        else if (name == "concurrent") concurrent();
        else if (name == "accept_errors") accept_errors();
        else if (name == "exhaustion") {
#if defined(_WIN32)
            // Windows에는 프로세스 기술자 한도로 accept 실패를 재현할 방법이 없다.
            std::cout << "SKIP " << name << '\n';
            return 77;
#else
            exhaustion();
#endif
        }
        else throw std::runtime_error("unknown case");
        std::cout << "PASS " << name << '\n';
    } catch (const std::exception& error) { std::cerr << "FAIL " << error.what() << '\n'; return 1; }
}
