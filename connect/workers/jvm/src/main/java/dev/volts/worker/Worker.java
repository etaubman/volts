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
    private boolean drained;
    private boolean checkpointSent;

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
                    Hello hello = frame.getHello();
                    if (epoch != 0 || hello.getMajor() != 1 || !principal.equals(hello.getPrincipal())
                            || !schema.equals(hello.getSchema())
                            || !hello.getCapabilitiesList().containsAll(java.util.List.of("credit","checkpoint"))) {
                        throw new IllegalStateException();
                    }
                    epoch = frame.getEpoch();
                    sender.onNext(message().setHeartbeat(Heartbeat.newBuilder().setCounter(1)).build());
                }
                case HEARTBEAT -> credit();
                case RECORD -> {
                    var record = frame.getRecord();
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
                    var outcome = confirmed ? Settlement.Outcome.CONFIRMED : Settlement.Outcome.UNCERTAIN;
                    sender.onNext(message().setSettle(Settlement.newBuilder()
                            .setEventId(record.getEventId()).setOrdinal(last).setOutcome(outcome)).build());
                }
                case CHECKPOINT -> {
                    if (frame.getCheckpoint().getThrough() != last) throw new IllegalStateException();
                    if (!checkpointSent) {
                        plugin.checkpoint(last);
                        checkpointSent = true;
                        sender.onNext(frame);
                    } else {
                        checkpointSent = false;
                        credit();
                    }
                }
                case DRAIN -> {
                    if (last != 0 && frame.getDrain().getThrough() != last) throw new IllegalStateException();
                    if (!drained) {
                        drained = true;
                        sender.onNext(frame);
                    } else {
                        sender.onCompleted();
                        result.complete(frame.getDrain().getThrough());
                    }
                }
                default -> throw new IllegalStateException();
            }
        } catch (Exception failure) {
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
