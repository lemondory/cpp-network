#include <cpp_network/establishment.hpp>

#include <asio/post.hpp>
#include <asio/steady_timer.hpp>
#include <algorithm>
#include <atomic>
#include <stdexcept>
#include <utility>

namespace cpp_network {

struct Connector::Impl : std::enable_shared_from_this<Impl> {
    SerialExecutor serial;
    SerialSocket socket;
    asio::steady_timer timer;
    const asio::ip::tcp::endpoint remote;
    const Clock::time_point deadline;
    OnComplete on_complete;
    std::atomic<bool> start_requested{false};
    std::atomic<bool> cancel_requested{false};
    bool decided = false;
    bool connecting = false;
    bool timing = false;
    bool notified = false;
    ConnectStatus status = ConnectStatus::io_error;
    std::error_code error;

    Impl(asio::any_io_executor executor, asio::ip::tcp::endpoint endpoint,
         Clock::time_point due, OnComplete callback)
        : serial(asio::make_strand(std::move(executor))), socket(serial), timer(serial),
          remote(endpoint), deadline(due), on_complete(std::move(callback)) {
        if (!remote.port() || !on_complete)
            throw std::invalid_argument("remote port and completion callback required");
    }

    void notify_complete() {
        if (!decided || connecting || timing || notified) return;
        notified = true;
        ConnectResult result{status, error, std::nullopt};
        if (status == ConnectStatus::connected) result.socket.emplace(std::move(socket));
        auto callback = std::move(on_complete);
        // 완료 콜백 예외는 실행 풀로 전파하지 않으며 두 번째 완료를 만들지 않는다.
        try { callback(std::move(result)); } catch (...) {}
    }

    void decide(ConnectStatus value, std::error_code failure = {}) {
        if (decided) return;
        decided = true;
        status = value;
        error = failure;
        timer.cancel();
        if (status != ConnectStatus::connected) {
            std::error_code ignored;
            socket.close(ignored);
        }
        // 취소된 timer/connect 핸들러까지 회수한 뒤 소켓을 전달한다.
        notify_complete();
    }

    void begin() {
        if (decided) return;
        if (cancel_requested) { decide(ConnectStatus::cancelled, asio::error::operation_aborted); return; }
        if (Clock::now() >= deadline) { decide(ConnectStatus::timed_out, asio::error::timed_out); return; }
        timer.expires_at(deadline);
        timing = true;
        timer.async_wait([self = shared_from_this()](std::error_code failure) {
            self->timing = false;
            if (!failure && !self->decided) {
                if (self->cancel_requested)
                    self->decide(ConnectStatus::cancelled, asio::error::operation_aborted);
                else self->decide(ConnectStatus::timed_out, asio::error::timed_out);
            }
            self->notify_complete();
        });
        connecting = true;
        socket.async_connect(remote, [self = shared_from_this()](std::error_code failure) {
            self->connecting = false;
            if (!self->decided) {
                if (self->cancel_requested)
                    self->decide(ConnectStatus::cancelled, asio::error::operation_aborted);
                else if (Clock::now() >= self->deadline)
                    self->decide(ConnectStatus::timed_out, asio::error::timed_out);
                else self->decide(failure ? ConnectStatus::io_error : ConnectStatus::connected, failure);
            }
            self->notify_complete();
        });
    }
};

Connector::Connector(asio::any_io_executor executor, asio::ip::tcp::endpoint endpoint,
                     Clock::time_point deadline, OnComplete callback)
    : impl_(std::make_shared<Impl>(std::move(executor), endpoint, deadline, std::move(callback))) {}
Connector::~Connector() { cancel(); }
void Connector::start() {
    if (impl_->start_requested.exchange(true)) return;
    asio::post(impl_->serial, [self = impl_] { self->begin(); });
}
void Connector::cancel() {
    if (impl_->cancel_requested.exchange(true)) return;
    asio::post(impl_->serial, [self = impl_] {
        self->decide(ConnectStatus::cancelled, asio::error::operation_aborted);
    });
}

AcceptErrorAction classify_accept_error(std::error_code error) noexcept {
    // 대기 중이던 연결 하나의 실패. Linux accept(2)는 TCP의 망 오류를 EAGAIN처럼 재시도하라고 안내한다.
    if (error == asio::error::connection_aborted || error == asio::error::connection_reset ||
        error == asio::error::interrupted || error == asio::error::try_again ||
        error == asio::error::would_block || error == asio::error::timed_out ||
        error == asio::error::network_down || error == asio::error::network_unreachable ||
        error == asio::error::host_unreachable || error == asio::error::no_protocol_option ||
        error == asio::error::operation_not_supported || error == std::errc::protocol_error)
        return AcceptErrorAction::retry;
    // 프로세스·시스템 자원 고갈. 연결이 대기열에 남아 즉시 재시도하면 같은 실패가 반복된다.
    if (error == asio::error::no_descriptors || error == asio::error::no_buffer_space ||
        error == asio::error::no_memory || error == std::errc::too_many_files_open_in_system)
        return AcceptErrorAction::back_off;
    return AcceptErrorAction::stop;
}

struct Listener::Impl : std::enable_shared_from_this<Impl> {
    const asio::any_io_executor executor;
    SerialExecutor serial;
    asio::ip::tcp::acceptor acceptor;
    asio::steady_timer retry_timer;
    asio::ip::tcp::endpoint endpoint;
    ListenerCallbacks callbacks;
    const std::chrono::milliseconds backoff_min;
    const std::chrono::milliseconds backoff_max;
    std::chrono::milliseconds backoff;
    std::optional<SerialSocket> incoming;
    std::atomic<bool> start_requested{false};
    std::atomic<bool> close_requested{false};
    std::atomic<bool> resume_requested{false};
    bool started = false;
    bool paused = false;
    bool accepting = false;
    bool waiting = false;
    bool closing = false;
    bool notified = false;
    ListenerResult result{ListenerCloseReason::local, {}};

    Impl(asio::any_io_executor execution, asio::ip::tcp::endpoint bind_to,
         ListenerConfig config, ListenerCallbacks handlers)
        : executor(std::move(execution)), serial(asio::make_strand(executor)),
          acceptor(serial), retry_timer(serial), callbacks(std::move(handlers)),
          backoff_min(config.accept_backoff_min), backoff_max(config.accept_backoff_max),
          backoff(config.accept_backoff_min) {
        if (config.backlog <= 0 || !callbacks.on_accept || !callbacks.on_closed)
            throw std::invalid_argument("positive backlog and accept/close callbacks required");
        if (backoff_min.count() <= 0 || backoff_max < backoff_min)
            throw std::invalid_argument("accept backoff must be positive and min <= max");
        acceptor.open(bind_to.protocol());
        acceptor.bind(bind_to);
        acceptor.listen(config.backlog);
        endpoint = acceptor.local_endpoint();
    }

    void notify_closed() {
        // 취소한 accept와 재시도 타이머 핸들러를 모두 회수한 뒤에 한 번만 알린다.
        if (!closing || accepting || waiting || notified) return;
        notified = true;
        incoming.reset();
        callbacks.on_accept = {};
        callbacks.on_accept_error = {};
        auto callback = std::move(callbacks.on_closed);
        try { callback(result); } catch (...) {}
    }

    void stop(ListenerCloseReason reason, std::error_code failure = {}) {
        if (!closing) {
            closing = true;
            result = {reason, failure};
            std::error_code ignored;
            acceptor.close(ignored);
            retry_timer.cancel();
        }
        notify_closed();
    }

    void wait_then_accept() {
        waiting = true;
        retry_timer.expires_after(backoff);
        backoff = std::min(backoff * 2, backoff_max);
        retry_timer.async_wait([self = shared_from_this()](std::error_code) {
            self->waiting = false;
            // 취소(종료 요청)든 만료든 상태를 다시 확인하고 진행한다.
            if (self->closing || self->close_requested) {
                self->stop(ListenerCloseReason::local);
                return;
            }
            self->accept_next();
        });
    }

    void handle_failure(std::error_code failure) {
        const auto action = classify_accept_error(failure);
        if (action == AcceptErrorAction::stop) {
            stop(ListenerCloseReason::io_error, failure);
            return;
        }
        if (callbacks.on_accept_error) {
            try { callbacks.on_accept_error(failure, action); }
            catch (...) { stop(ListenerCloseReason::callback_error); return; }
        }
        if (action == AcceptErrorAction::back_off) wait_then_accept();
        else accept_next();
    }

    void accept_next() {
        if (closing) return;
        if (close_requested) { stop(ListenerCloseReason::local); return; }
        // 재시도 대기 중의 resume은 대기를 건너뛰지 않는다. 타이머 핸들러가 이어서 받는다.
        if (!started || paused || accepting || waiting) return;
        incoming.emplace(asio::make_strand(executor));
        accepting = true;
        acceptor.async_accept(*incoming, [self = shared_from_this()](std::error_code failure) {
            self->accepting = false;
            if (self->closing || self->close_requested) {
                self->stop(ListenerCloseReason::local);
                return;
            }
            if (failure) {
                self->incoming.reset();
                self->handle_failure(failure);
                return;
            }
            self->backoff = self->backoff_min;
            auto socket = std::move(*self->incoming);
            self->incoming.reset();
            try { self->paused = !self->callbacks.on_accept(std::move(socket)); }
            catch (...) { self->stop(ListenerCloseReason::callback_error); return; }
            self->accept_next();
        });
    }
};

Listener::Listener(asio::any_io_executor executor, asio::ip::tcp::endpoint endpoint,
                   ListenerConfig config, ListenerCallbacks callbacks)
    : impl_(std::make_shared<Impl>(std::move(executor), endpoint, config, std::move(callbacks))) {}
Listener::~Listener() { close(); }
void Listener::start() {
    if (impl_->start_requested.exchange(true)) return;
    asio::post(impl_->serial, [self = impl_] { self->started = true; self->accept_next(); });
}
void Listener::resume() {
    if (impl_->close_requested || impl_->resume_requested.exchange(true)) return;
    asio::post(impl_->serial, [self = impl_] {
        self->resume_requested = false;
        self->paused = false;
        self->accept_next();
    });
}
void Listener::close() {
    if (impl_->close_requested.exchange(true)) return;
    asio::post(impl_->serial, [self = impl_] { self->stop(ListenerCloseReason::local); });
}
asio::ip::tcp::endpoint Listener::local_endpoint() const { return impl_->endpoint; }

} // cpp_network 네임스페이스 끝
