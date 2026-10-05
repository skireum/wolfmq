-module(wolfmq_tests).

%% The vendored erlang.mk predates OTP 28 (`make eunit` dies in DEPEND),
%% so run it by hand:
%%   mkdir -p /tmp/wq && cp src/wolfmq.app.src /tmp/wq/wolfmq.app &&
%%   erlc -o /tmp/wq src/*.erl test/*.erl &&
%%   erl -noshell -pa /tmp/wq -eval 'halt(case eunit:test(wolfmq_tests, [verbose]) of ok -> 0; _ -> 1 end).'

-include_lib("eunit/include/eunit.hrl").

-export([report_dict/2]).
-export([log/2]).

%% Far below the 1 s heartbeat a missed wake-up falls back to, far
%% above scheduling noise.
-define(MAX_WAIT_MS, 300).

wolfmq_test_() ->
    {setup,
        fun() -> {ok, Apps} = application:ensure_all_started(wolfmq), Apps end,
        fun(Apps) -> [application:stop(A) || A <- lists:reverse(Apps)] end,
        [{timeout, 30, fun steady_stream_never_waits_for_heartbeat/0},
         {timeout, 30, fun burst_is_drained_at_once/0},
         {timeout, 30, fun messages_keep_their_order/0},
         {timeout, 30, fun worker_shows_queue_and_task_while_running/0},
         {timeout, 30, fun long_task_is_reported/0}]}.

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

%% process_info(Worker, dictionary) names the queue and the running task
%% (name and arity, never the arguments), and the task keys go away once
%% it is done.
worker_shows_queue_and_task_while_running() ->
    Self = self(),
    QueueId = {?MODULE, dict},
    ok = wolfmq:push(QueueId, {?MODULE, report_dict, [Self, mfa]}),
    {Worker, MfaDict} = await_dict(mfa),
    ?assertEqual(QueueId, proplists:get_value('$wolfmq_queue', MfaDict)),
    ?assertEqual({?MODULE, report_dict, 2}, proplists:get_value('$wolfmq_task', MfaDict)),
    ?assert(is_integer(proplists:get_value('$wolfmq_task_started', MfaDict))),

    ok = wolfmq:push(QueueId, {fun ?MODULE:report_dict/2, [Self, fun_args]}),
    {_, FunArgsDict} = await_dict(fun_args),
    ?assertEqual({?MODULE, report_dict, 2}, proplists:get_value('$wolfmq_task', FunArgsDict)),

    ok = wolfmq:push(QueueId, fun() -> report_dict(Self, closure) end),
    {_, ClosureDict} = await_dict(closure),
    {?MODULE, ClosureName, 0} = proplists:get_value('$wolfmq_task', ClosureDict),
    ?assertMatch("-worker_shows_queue_and_task_while_running/0-fun-" ++ _, atom_to_list(ClosureName)),

    %% Done: the task keys are gone, the queue stays.
    ?assert(wait_until(fun() ->
        {dictionary, Dict} = erlang:process_info(Worker, dictionary),
        not lists:keymember('$wolfmq_task', 1, Dict)
            andalso not lists:keymember('$wolfmq_task_started', 1, Dict)
            andalso lists:keymember('$wolfmq_queue', 1, Dict)
    end)).

report_dict(Pid, Tag) ->
    Pid ! {dict, Tag, self(), erlang:get()},
    ok.

await_dict(Tag) ->
    receive {dict, Tag, Worker, Dict} -> {Worker, Dict} after 5000 -> error({no_report, Tag}) end.

%% A task past the threshold gets a warning naming the queue and the task.
long_task_is_reported() ->
    ok = application:set_env(wolfmq, long_task_warning, 1),
    ok = logger:add_handler(?MODULE, ?MODULE, #{config => #{pid => self()}}),
    try
        Self = self(),
        QueueId = {?MODULE, long},  % a new queue, so its worker reads the 1 s threshold
        ok = wolfmq:push(QueueId, fun() -> timer:sleep(1500), Self ! long_done, ok end),
        receive long_done -> ok after 5000 -> error(long_task_never_finished) end,
        Warning = receive {logged, warning, Text} -> Text after 1000 -> error(no_warning) end,
        ?assertNotEqual(nomatch, string:find(Warning, "wolfmq task running for 1 s")),
        ?assertNotEqual(nomatch, string:find(Warning, io_lib:format("~0p", [QueueId]))),
        ?assertNotEqual(nomatch, string:find(Warning, "long_task_is_reported/0-fun-")),
        ?assertNotEqual(nomatch, string:find(Warning, "timer,sleep")),
        %% It finished: no repeat warning a threshold later.
        receive {logged, warning, Again} -> error({repeated, Again}) after 1200 -> ok end
    after
        _ = logger:remove_handler(?MODULE),
        ok = application:unset_env(wolfmq, long_task_warning)
    end.

%% logger handler: forward warnings to the test process.
log(#{level := warning, msg := {Format, Args}}, #{config := #{pid := Pid}}) ->
    Pid ! {logged, warning, lists:flatten(io_lib:format(Format, Args))};
log(_Event, _Config) ->
    ok.

wait_until(Check) ->
    wait_until(Check, 100).

wait_until(_Check, 0) ->
    false;
wait_until(Check, N) ->
    case Check() of
        true -> true;
        false -> timer:sleep(10), wait_until(Check, N - 1)
    end.
