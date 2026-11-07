This is a list of what I believe remains to be instrumented fpr deterministic simulation covering Time, IO, Random, and Thread execution ordering determinism.

Bugs:
- [ ] ScheduledExecutorService hang on shutdown sometimes, seems to not affect other types of pooled threads

Time:
- [X] System.currentTimeMillis - replace with the simulations clock
- [X] System.nanoTime - replace with the simulations clock
- [X] Instant.now() - replace with the simulations clock
- [ ] Clock.systemDefaultZone(), Clock.systemUTC()
- [ ] VM.getNanoTimeAdjustment() 
- [ ] Calendar, Date
- [ ] Clock.system(zone), Clock.offset(zone,duration)
- [ ] LocalDate.now(), LocalTime.now(), LocalDateTime.now(), ZoneDateTime.now()

VirtualThread:
- [X] VirtualThread.scheduler field initialized with the simulations deterministic scheduler instead of default ForkJoinPool
- [X] VirtualThread.<init> Prevent static block from starting VirtualThread-unblocker thread
- [X] VirtualThread.schedule(...) send calls to DelayedTaskSchedulers.schedule to the simulations ScheduledExecutorService

Random:
- [X] new Random(...) - replace all instantiations with the simulations single instance
- [X] ThreadLocalRandom
- [ ] new SecureRandom(...) - Instrument with SecureRandomSpi
- [ ] RandomGeneratorFactory

Executors & Threads:
- [x] Executors.defaultThreadFactory() - virtual thread ThreadFactory
- [x] Thread.ofVirtual().scheduler - initialize field with the simulations deterministic scheduler #TODO this currently is initialized extremely late 
- [X] CompletableFuture.defaultExecutor()
- [ ] Thread.ofPlatform()
- [ ] new Thread(...)
- [ ] Timer
- ~~Classes that extend Thread~~ internal cForkJoinWorkerThread, PrivilegedThread, PrivilegedThreadFactory, TimerThread, DelayScheduler
- ~~ThreadLocal~~

ForkjoinPool:
- [ ] SubmissionPublisher() uses ForkJoinPool.asyncCommonPool() - tricky to replace
- [ ] CompleteableFuture.delayedExecutor(...), CompletableFuture.orTimeout(...) usage of ForkJoinPool.scheduleDelayedTask(new ScheduledForkJoinTask<Void>(...)) 
- Classes that extend ForkJoinTask AbstractTask, CountedCompleter, RecursiveTask, CountedCompleter, Collection.parallelStream(), Stream.parallel(), ScheduledForkJoinTask

java.nio, java.io, java.net:
- [x] SocketImpl - extend SocketImpl to make an in memory network
- [x] FileSystem - JimFS or https://github.com/marschall/memoryfilesystem
- [ ] DatagramSocketImpl - extend DatagramSocketImpl to make an in memory network
- [ ] SelectorProvider or higher level equivalent - In Memory Netty LocalServerChannel,LocalChannel, LocalIoHandler.newFactory()

ImmutableCollections:
- [ ] SALT32L, REVERSE

volatile:
- [ ] volatile fields - add Thread.yield() before or after access

node partitioned:
- [ ] class loader
- [ ] file system - separate class loader?
- [ ] clock skew - separate class loader?
- [ ] network loopback and localhost

NOTE: Native calls, ThreadLocals and anything that extends Thread will not be able to use this simulation. However, I am hopeful that they will not actually impact the utility of this endeavor.

Project Priorities:
- [x] implement base network latency
- [x] implement chaos scheduler
- [x] implement network chaos
- [ ] create some simple examples with chaos and multiple nodes
- [ ] setup system under test method hook in AgentSimulation.start(...) because main thread is a real thread that can introduce indeterminism and block 
- [ ] figure out rare hangs when closing scheduled executors
- [ ] cleanup TODO's
- [ ] use the more detailed determinismStats
- [ ] README.md describe why you would use this library and then give some quick examples
- [ ] create github repo
- [ ] see if switch to java.lang.classfile API is simpler
- [ ] figure out best way to instrument default file system
- [ ] Java 27+ way to instrument SocketImpl
- [ ] ring or binary tree cluster

Interesting things to do in the future
- [ ] Java coverage guided fuzz testing https://github.com/rohanpadhye/jqf
- [ ] setup agent contribution guide and skills
