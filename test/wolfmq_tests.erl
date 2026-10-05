-module(wolfmq_tests).

%% The vendored erlang.mk predates OTP 28 (`make eunit` dies in DEPEND),
%% so run it by hand:
%%   mkdir -p /tmp/wq && cp src/wolfmq.app.src /tmp/wq/wolfmq.app &&
%%   erlc -o /tmp/wq src/*.erl test/*.erl &&
%%   erl -noshell -pa /tmp/wq -eval 'halt(case eunit:test(wolfmq_tests, [verbose]) of ok -> 0; _ -> 1 end).'

-include_lib("eunit/include/eunit.hrl").

%% Far below the 1 s heartbeat a missed wake-up falls back to, far
%% above scheduling noise.
-define(MAX_WAIT_MS, 300).

wolfmq_test_() ->
    {setup,
        fun() -> {ok, Apps} = application:ensure_all_started(wolfmq), Apps end,
        fun(Apps) -> [application:stop(A) || A <- lists:reverse(Apps)] end,
        [{timeout, 30, fun steady_stream_never_waits_for_heartbeat/0},
         {timeout, 30, fun burst_is_drained_at_once/0},
         {timeout, 30, fun messages_keep_their_order/0}]}.

%% Tasks arriving one by one into a busy queue run as soon as the
%% previous one is done. Before 0.6.1.2 nearly every one of them
%% waited for the heartbeat: a push only woke the worker when the
%% queue looked empty, and "empty" came from a size counter that lags
%% behind deletes.
steady_stream_never_waits_for_heartbeat() ->
    Self = self(),
    QueueId = {?MODULE, stream},
    Ids = [begin
        Pushed = erlang:monotonic_time(millisecond),
        ok = wolfmq:push(QueueId, fun() ->
            Self ! {ran, I, erlang:monotonic_time(millisecond) - Pushed},
            timer:sleep(1),
            ok
        end),
        timer:sleep(1),
        I
    end || I <- lists:seq(1, 200)],
    Waits = [receive {ran, I, W} -> W after 5000 -> error({never_ran, I}) end || I <- Ids],
    ?assertEqual([], [W || W <- Waits, W > ?MAX_WAIT_MS]).

burst_is_drained_at_once() ->
    Self = self(),
    QueueId = {?MODULE, burst},
    Start = erlang:monotonic_time(millisecond),
    [ok = wolfmq:push(QueueId, fun() -> Self ! {ran, I}, ok end) || I <- lists:seq(1, 100)],
    [receive {ran, I} -> ok after 5000 -> error({never_ran, I}) end || I <- lists:seq(1, 100)],
    ?assert(erlang:monotonic_time(millisecond) - Start < ?MAX_WAIT_MS).

messages_keep_their_order() ->
    Self = self(),
    QueueId = {?MODULE, order},
    [ok = wolfmq:push(QueueId, fun() -> Self ! {ran, I}, ok end) || I <- lists:seq(1, 100)],
    Got = [receive {ran, I} -> I after 5000 -> error({missing, I}) end || I <- lists:seq(1, 100)],
    ?assertEqual(lists:seq(1, 100), Got).
