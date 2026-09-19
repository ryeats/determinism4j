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
- [ ] volatile fields - add Thread.yield() before or after

node partitioned:
- [ ] class loader
- [ ] file system - separate class loader?
- [ ] clock skew - separate class loader?
- [ ] network loopback and localhost

NOTE: Native calls, ThreadLocals and anything that extends Thread will not be able to use this simulation. However, I am hopeful that they will not actually impact the utility of this endeavor.