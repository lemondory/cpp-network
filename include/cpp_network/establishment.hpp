#pragma once

#include <asio/ip/tcp.hpp>
#include <asio/strand.hpp>
#include <chrono>
#include <functional>
#include <memory>
#include <optional>
#include <system_error>

namespace cpp_network {

using SerialExecutor = asio::strand<asio::any_io_executor>;
using SerialSocket = asio::basic_stream_socket<asio::ip::tcp, SerialExecutor>;

enum class ConnectStatus { connected, cancelled, timed_out, io_error };
struct ConnectResult {
    ConnectStatus status;
    std::error_code error;
    // connected일 때만 소켓 소유권을 전달한다. Connection에 이동해서 사용할 수 있다.
    std::optional<SerialSocket> socket;
};

// 한 객체가 접속 한 번을 담당한다. 재시도는 새 객체로 명시적으로 시작한다.
// start/cancel은 여러 스레드에서 호출 가능하고 중복 요청은 합쳐진다.
// 파괴는 cancel을 요청한다. 완료 통지까지 실행 문맥을 유지해야 한다.
class Connector {
public:
    using Clock = std::chrono::steady_clock;
    using OnComplete = std::function<void(ConnectResult)>;
    Connector(asio::any_io_executor executor, asio::ip::tcp::endpoint remote,
              Clock::time_point deadline, OnComplete on_complete);
    ~Connector();
    Connector(const Connector&) = delete;
    Connector& operator=(const Connector&) = delete;
    void start();
    void cancel();
private:
    struct Impl;
    std::shared_ptr<Impl> impl_;
};

enum class ListenerCloseReason { local, io_error, callback_error };
struct ListenerResult {
    ListenerCloseReason reason;
    std::error_code error;
};

// accept 실패에 대한 Listener의 처리.
// retry: 대기 중이던 연결 하나만 실패했으므로 곧바로 다음 연결을 받는다.
// back_off: 파일 기술자·메모리 고갈이다. Linux는 실패한 연결을 대기열에 남겨 즉시 재시도하면
//           같은 실패가 쉬지 않고 반복되므로 간격을 두고 다시 받는다. 자원이 풀리면 수락이 이어진다.
// stop: 수신 소켓 자체를 쓸 수 없으므로 io_error로 Listener를 종료한다.
enum class AcceptErrorAction { retry, back_off, stop };
[[nodiscard]] AcceptErrorAction classify_accept_error(std::error_code error) noexcept;

struct ListenerConfig {
    int backlog = 128;
    // back_off 재시도 간격. 실패가 이어지면 두 배씩 늘려 최대값에서 멈추고 수락이 성공하면 처음 값으로 돌아간다.
    std::chrono::milliseconds accept_backoff_min{10};
    std::chrono::milliseconds accept_backoff_max{1000};
};
struct ListenerCallbacks {
    // 소켓 소유권을 전달한다. false는 다음 accept를 멈추며 resume으로 재개한다.
    std::function<bool(SerialSocket)> on_accept;
    std::function<void(ListenerResult)> on_closed;
    // 선택. Listener를 종료하지 않은 accept 실패(retry, back_off)를 알린다. 예외는 callback_error 종료로 처리한다.
    std::function<void(std::error_code, AcceptErrorAction)> on_accept_error{};
};

// 생성 시 bind/listen한다. start 이후 accept는 한 개씩 비동기로 실행한다.
// start/resume/close는 여러 스레드에서 호출 가능하며 객체 이동·파괴와 겹치면 안 된다.
// 각 수락 소켓은 별도의 strand를 가진다. Listener 종료는 이미 전달한 소켓을 닫지 않는다.
// accept 실패는 classify_accept_error 분류를 따르며 stop인 경우에만 Listener가 종료된다.
class Listener {
public:
    Listener(asio::any_io_executor executor, asio::ip::tcp::endpoint endpoint,
             ListenerConfig config, ListenerCallbacks callbacks);
    ~Listener();
    Listener(const Listener&) = delete;
    Listener& operator=(const Listener&) = delete;
    void start();
    void resume();
    void close();
    // 생성 시 확정한 주소의 사본이며 종료 뒤에도 조회할 수 있다.
    [[nodiscard]] asio::ip::tcp::endpoint local_endpoint() const;
private:
    struct Impl;
    std::shared_ptr<Impl> impl_;
};

} // cpp_network 네임스페이스 끝
