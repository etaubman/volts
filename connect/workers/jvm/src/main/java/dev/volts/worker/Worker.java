package dev.volts.worker;

import dev.volts.worker.rpc.*;
import io.grpc.ManagedChannel;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.netty.shaded.io.netty.channel.epoll.EpollDomainSocketChannel;
import io.grpc.netty.shaded.io.netty.channel.epoll.EpollEventLoopGroup;
import io.grpc.netty.shaded.io.netty.channel.unix.DomainSocketAddress;
import io.grpc.stub.StreamObserver;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Path;
import java.util.ServiceLoader;
import java.util.concurrent.*;

public final class Worker implements StreamObserver<Envelope> {
    private static final int LIMIT = 65536;
    private final WorkerPlugin plugin;
    private final String principal;
    private final String schema;
    private final CompletableFuture<Long> result = new CompletableFuture<>();
    private StreamObserver<Envelope> sender;
    private long epoch;
    private long last;
    private enum Phase { HELLO, HEARTBEAT, CREDIT, SETTLED, CHECKPOINT, DRAIN, CLOSED }
    private Phase phase = Phase.HELLO;

    private void require(Phase expected) {
        if (phase != expected) throw new IllegalStateException();
    }

    private Worker(WorkerPlugin plugin, String principal, String schema) {
        this.plugin = plugin;
        this.principal = principal;
        this.schema = schema;
    }

    private Envelope.Builder message() { return Envelope.newBuilder().setEpoch(epoch); }

    private void run(ManagedChannel channel) throws Exception {
        sender = SupervisorGrpc.newStub(channel).run(this);
        Hello.Builder hello = Hello.newBuilder().setPrincipal(principal).setSchema(schema)
                .setMajor(1).setMinor(Integer.getInteger("worker.minor", 1))
                .addCapabilities("credit").addCapabilities("checkpoint");
        if (plugin.idempotent()) hello.addCapabilities("idempotent");
        sender.onNext(message().setHello(hello).build());
        result.get(60, TimeUnit.SECONDS);
    }

    private void credit() {
        plugin.beforeCredit();
        phase = Phase.CREDIT;
        sender.onNext(message().setCredit(Credit.newBuilder().setRecords(1).setBytes(LIMIT)).build());
    }

    @Override public void onNext(Envelope frame) {
        try {
            if (frame.getEpoch() == 0 || (epoch != 0 && epoch != frame.getEpoch())) {
                throw new IllegalStateException();
            }
            if (epoch == 0 && !frame.hasHello()) throw new IllegalStateException();
            switch (frame.getOpCase()) {
                case HELLO -> {
                    require(Phase.HELLO);
                    Hello hello = frame.getHello();
                    if (epoch != 0 || hello.getMajor() != 1 || !principal.equals(hello.getPrincipal())
                            || !schema.equals(hello.getSchema())
                            || !hello.getCapabilitiesList().containsAll(java.util.List.of("credit","checkpoint"))) {
                        throw new IllegalStateException();
                    }
                    if (hello.getCapabilitiesList().contains("idempotent") && !plugin.idempotent()) {
                        throw new IllegalStateException();
                    }
                    epoch = frame.getEpoch();
                    phase = Phase.HEARTBEAT;
                    sender.onNext(message().setHeartbeat(Heartbeat.newBuilder().setCounter(1)).build());
                }
                case HEARTBEAT -> {
                    require(Phase.HEARTBEAT);
                    if (frame.getHeartbeat().getCounter() != 1) throw new IllegalStateException();
                    credit();
                }
                case RECORD -> {
                    require(Phase.CREDIT);
                    var record = frame.getRecord();
                    if (record.getOrdinal() <= 0 || record.getEventId().isEmpty()) throw new IllegalStateException();
                    if (!schema.equals(record.getSchema()) || record.getPayload().size() > LIMIT
                            || (last != 0 && record.getOrdinal() != last + 1)) {
                        throw new IllegalStateException();
                    }
                    boolean confirmed;
                    try {
                        confirmed = plugin.apply(record.getEventId(), record.getPayload().toByteArray());
                    } catch (Exception uncertain) {
                        confirmed = false;
                    }
                    last = record.getOrdinal();
                    phase = confirmed ? Phase.SETTLED : Phase.CLOSED;
                    var outcome = confirmed ? Settlement.Outcome.CONFIRMED : Settlement.Outcome.UNCERTAIN;
                    sender.onNext(message().setSettle(Settlement.newBuilder()
                            .setEventId(record.getEventId()).setOrdinal(last).setOutcome(outcome)).build());
                }
                case CHECKPOINT -> {
                    long through = frame.getCheckpoint().getThrough();
                    if (through <= 0) throw new IllegalStateException();
                    // A fresh stream may need to finish a prior epoch's barrier.
                    if (phase == Phase.CREDIT && last == 0) {
                        last = through;
                        phase = Phase.SETTLED;
                    }
                    if (through != last) throw new IllegalStateException();
                    if (phase == Phase.SETTLED) {
                        plugin.checkpoint(last);
                        phase = Phase.CHECKPOINT;
                        sender.onNext(frame);
                    } else {
                        require(Phase.CHECKPOINT);
                        credit();
                    }
                }
                case DRAIN -> {
                    long through = frame.getDrain().getThrough();
                    if (through < 0 || (last != 0 && through != last)) throw new IllegalStateException();
                    if (phase == Phase.CREDIT) {
                        last = through;
                        phase = Phase.DRAIN;
                        sender.onNext(frame);
                    } else {
                        require(Phase.DRAIN);
                        if (through != last) throw new IllegalStateException();
                        phase = Phase.CLOSED;
                        sender.onCompleted();
                        result.complete(through);
                    }
                }
                default -> throw new IllegalStateException();
            }
        } catch (Exception failure) {
            phase = Phase.CLOSED;
            result.completeExceptionally(new IllegalStateException("worker refused frame"));
        }
    }

    @Override public void onError(Throwable cause) {
        result.completeExceptionally(new IllegalStateException("worker stream failed: " + io.grpc.Status.fromThrowable(cause).getCode()));
    }

    @Override public void onCompleted() {
        if (!result.isDone()) result.completeExceptionally(new IllegalStateException("incomplete drain"));
    }

    public static void main(String[] args) throws Exception {
        if (args.length < 4) throw new IllegalArgumentException("socket principal schema provider [vendor jars]");
        URL[] jars = new URL[args.length - 4];
        for (int i = 4; i < args.length; i++) jars[i - 4] = Path.of(args[i]).toUri().toURL();
        try (URLClassLoader loader = new URLClassLoader(jars, Worker.class.getClassLoader())) {
            var plugins = ServiceLoader.load(WorkerPlugin.class, loader).stream().map(ServiceLoader.Provider::get)
                    .filter(p -> args[3].equals(p.name())).toList();
            if (plugins.size() != 1) throw new IllegalStateException("provider missing or ambiguous");
            var group = new EpollEventLoopGroup(1);
            var channel = NettyChannelBuilder.forAddress(new DomainSocketAddress(args[0]))
                    .overrideAuthority("localhost").eventLoopGroup(group).channelType(EpollDomainSocketChannel.class)
                    .maxInboundMessageSize(LIMIT + 1024).usePlaintext().build();
            try {
                new Worker(plugins.get(0), args[1], args[2]).run(channel);
            } finally {
                channel.shutdownNow();
                group.shutdownGracefully(0, 1, TimeUnit.SECONDS).sync();
            }
        }
    }
}
