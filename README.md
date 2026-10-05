WolfMQ 
============

WolfMQ is a small and fast Erlang message broker and queued task processor

Description
===========

**Wolfmq features:**
* Automatic creation and closing of the queues
* Use any term as a queue id
* Processes messages in the order in which they come
* Run different groups of queues on different supervisors
* By default, the queue is a task processor, but you can change behaviour



Getting Started
===============

```erl
1> application:start(wolfmq).
ok
2> 
2> QueueId = erlang:unique_integer([monotonic, positive]) rem 10.
1
3>
3> ok = wolfmq:push(QueueId, fun() -> io:format("Hello world!~n"), ok end).
Hello world!
ok
4> 
4> ok = wolfmq:push(QueueId, {io, format, ["Hello world!~n"]}).                
Hello world!
ok
```

Finding what a worker is busy with
==================================

While a task runs, its worker's process dictionary names the queue and
the task (name and arity, never the arguments):

```erl
1> erlang:process_info(Worker, dictionary).
{dictionary,[{'$wolfmq_queue',{default,{chat,42}}},
             {'$wolfmq_task',{epibox_chat,'-send/3-fun-0-',0}},
             {'$wolfmq_task_started',1790935866123},
             ...]}
```

A task that runs longer than `long_task_warning` seconds (application
env, default `30`, `0` turns it off) is logged as a warning with its
queue, task, the worker's memory and stack, and again every
`long_task_warning` seconds while it keeps running.

Project Chat Room
=================
[![Gitter chat](https://badges.gitter.im/gitterHQ/gitter.png)](https://gitter.im/erlangbureau/wolfmq)

