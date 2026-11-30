package loghub.receivers;

import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.security.Principal;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Stream;

import javax.net.ssl.SSLEngine;

import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.http2.Http2Frame;
import io.netty.handler.codec.http2.Http2Headers;
import io.netty.handler.ssl.ApplicationProtocolNames;
import loghub.BuildableConnectionContext;
import loghub.BuilderClass;
import loghub.VariablePath;
import loghub.grpc.GrpcProcessor;
import loghub.grpc.GrpcService;
import loghub.grpc.GrpcHeaderHandler;
import loghub.events.Event;
import loghub.grpc.GrpcStats;
import loghub.grpc.GrpcStreamHandler;
import loghub.grpc.GrpcStreamHandler.MethodInfo;
import loghub.metrics.Stats;
import loghub.netty.ChannelConsumer;
import loghub.netty.ConsumerProvider;
import loghub.netty.ContextExtractorGeneric;
import loghub.netty.HttpChannelConsumer;
import loghub.netty.NettyReceiver;
import loghub.netty.http.HttpProtocolVersion;
import loghub.netty.transport.AbstractIpTransport;
import loghub.netty.transport.NettyTransport;
import loghub.netty.transport.TRANSPORT;
import lombok.Getter;
import lombok.Setter;

import static loghub.netty.transport.NettyTransport.PRINCIPALATTRIBUTE;

@Blocking
@SelfDecoder
@BuilderClass(GrpcReceiver.Builder.class)
public class GrpcReceiver
        extends NettyReceiver<GrpcReceiver, Http2Frame, GrpcReceiver.Builder>
        implements ConsumerProvider {

     public static class Builder
             extends NettyReceiver.Builder<GrpcReceiver, Http2Frame, GrpcReceiver.Builder> {
         @Setter
         GrpcProcessor[] grpcCodecs;
         public Builder() {
             setTransport(TRANSPORT.TCP);
             setWithSSL(true);
         }

         @Override
         public GrpcReceiver build() {
             return new GrpcReceiver(this);
         }
     }

     public static Builder getBuilder() {
         return new Builder();
     }

    @Getter
    private final GrpcHeaderHandler<GrpcReceiver> dispatcher;
    private final ContextExtractorGeneric<Http2Frame, InetSocketAddress> resolver;
    private final Set<Channel> activeChannels = ConcurrentHashMap.newKeySet();

    protected GrpcReceiver(Builder builder) {
        super(builder);
        this.resolver = new ContextExtractorGeneric<>(Http2Frame.class, this::resolveConnectionContext);
        dispatcher = new GrpcHeaderHandler<>(new GrpcStats(this), this, builder.grpcCodecs);
    }

    private <A extends SocketAddress> BuildableConnectionContext<A> resolveConnectionContext(ChannelHandlerContext ctx, Http2Frame message) {
        return (BuildableConnectionContext<A>) getTransport().getNewConnectionContext(ctx, message);
    }

    @Override
    public void run() {
        Stats.registerHttpService(this);
        super.run();
    }

    @Override
    protected void tweakNettyBuilder(Builder builder, NettyTransport.Builder<?, Http2Frame, ?, ?> nettyTransportBuilder) {
        super.tweakNettyBuilder(builder, nettyTransportBuilder);
        if (nettyTransportBuilder instanceof AbstractIpTransport.Builder<?, ?, ?> ipTransportBuilder) {
            ipTransportBuilder.addApplicationProtocol(ApplicationProtocolNames.HTTP_2);
            ipTransportBuilder.setAlpnSelector(this::alpnSelector);
        }
    }

    public String alpnSelector(SSLEngine e, List<String> l) {
        if (l.contains(HttpProtocolVersion.HTTP_2.alpnId)) {
            return HttpProtocolVersion.HTTP_2.alpnId;
        } else {
            throw new IllegalStateException("HTTP/2 only");
        }
    }

    @Override
    public ChannelConsumer getConsumer() {
        HttpChannelConsumer.Builder builder = HttpChannelConsumer.getBuilder();
        builder.setLogger(logger)
               .setHolder(this)
               .setAuthHandler(getAuthenticationHandler())
               .setHttp2handler(this::registerHttp2Handler);
        return builder.build();
    }

    void registerHttp2Handler(Channel ch) {
        logger.debug("Starting new Channel {}", ch);
        ch.pipeline().addLast(resolver);
        ch.pipeline().addLast("gRPCDispatcher", dispatcher);
        ch.closeFuture().addListener(f -> activeChannels.remove(ch));
        activeChannels.add(ch);
    }

    public void publish(GrpcStreamHandler<?, ?> handler, Stream<Map<String, Object>> content) {
        Principal p = handler.getCurrentContext().channel().attr(PRINCIPALATTRIBUTE).get();
        BuildableConnectionContext<InetSocketAddress> cctx = getConnectionContext(handler.getCurrentContext());
        if (p != null) {
            cctx.setPrincipal(p);
        }
        content.forEach(m -> {
            Event ev = getEventsFactory().newEvent(cctx);

            // Extracting the headers information
            Http2Headers headers =  handler.getRequestHeaders();
            headers.iterator().forEachRemaining(e -> {
                String name = e.getKey().toString();
                String value = e.getValue().toString();
                switch (name) {
                    case ":path" -> ev.putAtPath(VariablePath.of("grpc", "header", "path"), value);
                    case ":authority" -> ev.putAtPath(VariablePath.of("grpc", "header", "host"), value);
                    case "user-agent" -> ev.putAtPath(VariablePath.of("grpc", "header", "user_agent"), value);
                    case ":method", ":scheme", "te", "content-type", "grpc-accept-encoding" -> {
                        // Pseudo-headers and gRPC headers with fixed values, so they carry no useful information
                    }
                    default -> ev.putAtPath(VariablePath.of("grpc", "header", name), value);
                }
            });

            // Storing the method data
            ev.putAtPath(VariablePath.of("grpc", "data"), m);

            // Storing the method information
            MethodInfo method = handler.getMethodInfo();
            ev.putAtPath(VariablePath.of("grpc", "method"), method.name());
            ev.putAtPath(VariablePath.of("grpc", "service"), method.service());

            send(ev);
        });
    }

    @Override
    public void close() {
        for (Channel c: Set.copyOf(activeChannels)) {
            c.pipeline().fireUserEventTriggered(GrpcService.CLOSE_EVENT);
            logger.trace("Closing active channel {}", c);
            c.close();
        }
        super.close();
    }

    @Override
    public String getReceiverName() {
        return "gRPCReceiver";
    }

    @Override
    protected String getThreadPrefix(Builder builder) {
        return "gRPC/" + getListen() + "/" + getPort();
    }

}
