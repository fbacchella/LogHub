package loghub.grpc;

import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

import com.google.protobuf.ByteString;
import com.google.protobuf.Descriptors.DescriptorValidationException;

import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import loghub.BuilderClass;
import lombok.Setter;

@BuilderClass(CentreonBroker.Builder.class)
public class CentreonBroker extends GrpcReceiverProcessor<Map<String, Object>> {

    @Setter
    public static class Builder extends GrpcReceiverProcessor.Builder<CentreonBroker, Map<String, Object>> {
        private String name = "BBDO-Client-Output-LogHub";
        private int ackBuffer = 100;
        private Duration ackTimeout = Duration.ofSeconds(10);

        @Override
        public CentreonBroker build() {
            return new CentreonBroker(this);
        }
    }

    private enum Protocol {
        UNKNOWN,
        LEGACY,
        FULL_GRPC
    }

    public static Builder getBuilder() {
        return new Builder();
    }

    private final CentreonBrokerDecoder decoder;
    private final AtomicInteger messageCountAtomic = new AtomicInteger();
    private final AtomicReference<Instant> lastAckSent = new AtomicReference<>(Instant.now());
    private final String name;
    private final int ackBuffer;
    private final Duration ackTimeout;
    private Protocol protocol;
    private int sourceId;
    private int destinationId;

    public CentreonBroker(Builder builder) {
        super(builder);
        this.name = builder.name;
        this.protocol = Protocol.UNKNOWN;
        this.ackBuffer = builder.ackBuffer;
        this.ackTimeout = builder.ackTimeout;
        try {
            decoder = new CentreonBrokerDecoder();
        } catch (DescriptorValidationException | IOException e) {
            throw new IllegalStateException("Failed to initialize CentreonBroker decoder", e);
        }
    }

    @Override
    public BinaryCodec getProtobufCodec() {
        return decoder;
    }

    @Override
    public GrpcService<Map<String, Object>, Map<String, Object>> getHandler(
            GrpcStreamHandler<Map<String, Object>, Map<String, Object>> handler, String qualifiedMethodName,
            ChannelHandlerContext ctx) {
        Channel channel = ctx.channel();
        return switch (qualifiedMethodName) {
            case "com.centreon.broker.stream.centreon_bbdo.exchange" ->
                    GrpcService.of(decoder, qualifiedMethodName, i -> exchange(handler, i), () -> doClose(handler, channel));
            default -> null;
        };
    }

    private Map<String, Object> exchange(GrpcStreamHandler<?, ?> handler, Map<String, Object> message) {
        int dstId = (int) message.remove("destination_id");
        int srcId = (int) message.remove("source_id");
        if (message.containsKey("buffer")) {
            return processBbdoPacket(handler, srcId, dstId, (BbdoPacket) message.get("buffer"));
        } else if (message.size() == 1) {
            String messageType = message.keySet().iterator().next();
            Map<String, Object> payload = (Map<String, Object>) message.get(messageType);
            messageType = messageType.substring(0, messageType.length() - 1);
            return processMessage(handler, messageType, srcId, dstId, payload);
        } else {
            logger.error("Unhandled command {}", message);
            return null;
        }
    }

    private Map<String, Object> processMessage(GrpcStreamHandler<?, ?> handler, String message,
            int srcId, int dstId, Map<String, Object> payload
    ) {
        return switch (message) {
            case "Welcome": {
                logger.info("Connected broker from {} for poller {}", payload.get("broker_name"), Optional.of(payload.get("poller_name")).orElse(""));
                protocol = Protocol.FULL_GRPC;
                this.sourceId = srcId;
                this.destinationId = dstId;
                Map<String, Object> welcome = new HashMap<>(payload);
                welcome.put("peer_type", "BROKER");
                welcome.remove("extensions");
                welcome.put("broker_name", name);
                welcome.remove("poller_id");
                welcome.remove("poller_name");
                yield Map.of("Welcome_", welcome, "destination_id", srcId, "source_id", dstId);
            }
            case "Stop":
                yield getAckMessage(messageCountAtomic.getAndSet(0)).orElse(null);
            case "Metric", "Status":
                yield checkAck();
            default:
                payload.put("messageType", message);
                publish(handler, Stream.of(payload));
                yield checkAck();
        };
    }

    private Map<String, Object> checkAck() {
        return Optional.of(messageCountAtomic.incrementAndGet())
                       .filter(c -> c > ackBuffer || lastAckSent.get().plus(ackTimeout).isBefore(Instant.now()))
                       .flatMap(c -> getAckMessage(messageCountAtomic.getAndSet(0)))
                       .map(m -> {
                            lastAckSent.set(Instant.now());
                            return m;
                       })
                       .orElse(null);
    }

    private Optional<Map<String, Object>> getAckMessage(int toAck) {
        logger.debug("Sending ack for {} messages to sender {}", toAck, sourceId);
        if (protocol == Protocol.LEGACY) {
            BbdoPacket outPacket = new BbdoPacket(
                    BbdoEvent.BBDO_PB_ACK,
                    0, 0, Map.of("acknowledged_events", toAck)
            );
            return Optional.of(Map.of("buffer", ByteString.copyFrom(outPacket.serialize(decoder)), "source_id", destinationId, "destination_id", sourceId));
        } else if (protocol == Protocol.FULL_GRPC) {
            return Optional.of(Map.of("Ack_", Map.of("acknowledged_events", toAck),
                    "source_id", destinationId, "destination_id", sourceId));
        } else {
            return Optional.empty();
        }
    }

    private Map<String, Object> processBbdoPacket(GrpcStreamHandler<?, ?> handler,
            int sourceId, int destinationId, BbdoPacket inPacket
    ) {
        BbdoPacket outPacket = switch (inPacket.event()) {
            case BbdoEvent.BBDO_WELCOME -> {
                protocol = Protocol.LEGACY;
                this.sourceId = sourceId;
                this.destinationId = destinationId;
                Map<String, Object> welcome = new HashMap<>(inPacket.payload());
                welcome.put("peer_type", "BROKER");
                welcome.remove("extensions");
                welcome.put("broker_name", name);
                yield new BbdoPacket(BbdoEvent.BBDO_WELCOME, inPacket.destinationId(), inPacket.sourceId(),
                        welcome);
            }
            case BbdoEvent.BBDO_PB_STOP -> // if stop request will force an ack latter
                    null;
            case BbdoEvent.STORAGE_PB_METRIC, BbdoEvent.STORAGE_PB_STATUS -> null;
            case Object o when inPacket.event().category == BbdoCategory.STORAGE -> null;
            default -> {
                Map<String, Object> buffer = Map.of("event", inPacket.event(), "destination_id",
                        inPacket.destinationId(), "source_id", inPacket.sourceId(), "data", inPacket.payload());
                publish(handler, Stream.of(Map.of("source_id", sourceId, "destination_id", destinationId, "buffer", buffer)));
                yield null;
            }
        };
        if (inPacket.event() == BbdoEvent.BBDO_PB_STOP) {
            return getAckMessage(messageCountAtomic.getAndSet(0)).orElse(null);
        } else if (outPacket == null) {
            return checkAck();
        } else {
            return Map.of("buffer", ByteString.copyFrom(outPacket.serialize(decoder)), "source_id", destinationId,
                    "destination_id", sourceId);
        }
    }

    private void doClose(GrpcStreamHandler<?, ?> handler, Channel channel) {
        int toAck = messageCountAtomic.getAndSet(0);
        getAckMessage(toAck).ifPresent(lastAck -> {
            byte[] messageBytes = decoder.encode("com.centreon.broker.stream.CentreonEvent", lastAck);
            handler.writeGrpcDataFrame(channel, messageBytes);
            handler.sendTrailers(channel, GrpcStatus.OK);
        });
    }

    @Override
    public String getServiceName() {
        return "com.centreon.broker.stream.centreon_bbdo";
    }

}
