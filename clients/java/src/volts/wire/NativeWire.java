package volts.wire;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

/** Native envelopes. Unsigned 64-bit fields retain their exact long bit patterns. */
public final class NativeWire {
    private NativeWire() {}
    public static final int MAX_FRAME = 1_048_576;
    private static final int METADATA = 0x8051;
    private static final int FIXED_METADATA = 0x8001;

    public enum Floor { APPLIED, WRITTEN, DURABLE }
    public enum Change { SNAPSHOT, UPSERT, DELETE, FILTER_EXIT }
    public record Row(long topicHandle, long subHandle, long offset, long version,
                      long dseq, long epoch, Change change, String key, byte[] payload,
                      long previousVersion, long ingestNs) {}

    private static void check(boolean ok) throws IOException {
        if (!ok) throw new IOException("Invalid native envelope");
    }

    private static byte[] name(String value) throws IOException {
        check(!value.isEmpty() && value.length() <= 256 && value.codePoints().noneMatch(Character::isISOControl));
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        check(bytes.length <= 256 && value.equals(new String(bytes, StandardCharsets.UTF_8)));
        return bytes;
    }

    /** Encode a replacement or a delete (empty payload) with producer identity. */
    public static byte[] publish(long topic, long rid, String key, String id, long seq,
                                 Long expected, Floor floor, byte[] body) throws IOException {
        check(topic > 0 && topic <= 0xffffffffL && rid != 0 && seq != 0);
        check(body.length <= WireDecoder.MAX_PAYLOAD_BYTES);
        byte[] k = name(key);
        byte[] p = name(id);
        int meta = 24 + k.length + p.length;
        int length = 48 + meta + body.length;
        return ByteBuffer.allocate(length)
                .putInt(length).put((byte) 1).put((byte) 10).putShort((short) 0)
                .putInt((int) topic).putInt(0).putLong(0).putLong(0).putLong(rid)
                .putInt(4 + meta).putShort((short) METADATA).putShort((short) meta)
                .put((byte) 1).put((byte) (body.length == 0 ? 1 : 0))
                .put((byte) floor.ordinal()).put((byte) (expected == null ? 0 : 1))
                .putShort((short) k.length).putShort((short) p.length)
                .putLong(expected == null ? 0 : expected).putLong(seq).put(k).put(p).put(body).array();
    }

    /** The separate volts.sbe.v1 profile allows an absent producer as null with sequence 0. */
    public static byte[] fixedPublish(long topic, long rid, String key, String id, long seq,
                                      Long expected, Floor floor, byte[] body) throws IOException {
        check(topic > 0 && topic <= 0xffffffffL && rid != 0 && (id == null) == (seq == 0));
        check(body.length <= WireDecoder.MAX_PAYLOAD_BYTES && (floor == Floor.APPLIED || floor == Floor.DURABLE));
        byte[] k = name(key);
        byte[] p = id == null ? null : name(id);
        check(p == null || p.length <= 128);
        int options = (expected == null ? 0 : 1) | (p == null ? 0 : 2);
        int meta = 6 + k.length + (expected == null ? 0 : 8) + (p == null ? 0 : 10 + p.length);
        int length = 48 + meta + body.length;
        ByteBuffer out = ByteBuffer.allocate(length)
                .putInt(length).put((byte) 1).put((byte) 10).putShort((short) 0)
                .putInt((int) topic).putInt(0).putLong(0).putLong(0).putLong(rid)
                .putInt(4 + meta).putShort((short) FIXED_METADATA).putShort((short) meta)
                .put((byte) (body.length == 0 ? 2 : 1)).put((byte) (floor == Floor.DURABLE ? 1 : 0))
                .put((byte) 0).put((byte) options).putShort((short) k.length).put(k);
        if (expected != null) out.putLong(expected);
        if (p != null) out.putShort((short) p.length).put(p).putLong(seq);
        return out.put(body).array();
    }

    /** Decode a server message only after selecting volts.sbe.v1. */
    public static Row fixedDelivery(byte[] bytes) throws IOException {
        return delivery(bytes, true);
    }

    /** Decode exactly one server message, with bounded TLV scanning and no JSON payload assumption. */
    public static Row delivery(byte[] bytes) throws IOException {
        return delivery(bytes, false);
    }

    private static Row delivery(byte[] bytes, boolean fixed) throws IOException {
        check(bytes.length >= 44 && bytes.length <= MAX_FRAME);
        check(Integer.toUnsignedLong(ByteBuffer.wrap(bytes).getInt(40)) <= (fixed ? 4096 : 1024));
        WireDecoder.Frame frame = new WireDecoder.Frame();
        check(WireDecoder.decode(bytes, frame) == WireDecoder.Outcome.OK && frame.consumed == bytes.length);
        WireDecoder.Header h = frame.header;
        check(h.command == 20 && h.flags == 0);
        check(fixed ? h.correlation == 0 && frame.extensions.size() <= 16 : h.ingestNs == 0 && h.correlation != 0);
        check(h.topicHandle != 0 && h.subHandle != 0 && h.sourceOffset != 0);
        check(frame.payload.length <= WireDecoder.MAX_PAYLOAD_BYTES);
        ByteBuffer meta = null;
        for (WireDecoder.Extension ext : frame.extensions) {
            if (ext.type < 0x8000) continue;
            check(ext.type == (fixed ? FIXED_METADATA : METADATA) && meta == null);
            meta = ByteBuffer.wrap(ext.value);
        }
        check(meta != null);
        if (fixed) {
            check(meta.remaining() >= 26);
            int kind = Byte.toUnsignedInt(meta.get());
            check(meta.get() == 0);
            int reason = Byte.toUnsignedInt(meta.get());
            check(meta.get() == 0 && (kind == 5) == (frame.payload.length == 0));
            Change change;
            if (kind == 3 && reason == 0) change = Change.SNAPSHOT;
            else if (kind == 4 && reason == 0) change = Change.UPSERT;
            else if (kind == 5 && reason == 1) change = Change.DELETE;
            else if (kind == 5 && reason == 2) change = Change.FILTER_EXIT;
            else throw new IOException("Unknown fixed SBE delivery");
            int len = Short.toUnsignedInt(meta.getShort());
            check(meta.remaining() == len + 20);
            String key = StandardCharsets.UTF_8.newDecoder().decode(meta.slice(meta.position(), len)).toString();
            name(key);
            meta.position(meta.position() + len);
            long epoch = Integer.toUnsignedLong(meta.getInt());
            long dseq = meta.getLong();
            long previous = meta.getLong();
            check(epoch != 0 && dseq != 0 && Long.compareUnsigned(previous, h.sourceOffset) < 0);
            return new Row(h.topicHandle, h.subHandle, h.sourceOffset, h.sourceOffset, dseq, epoch,
                    change, key, frame.payload, previous, h.ingestNs);
        }
        check(meta.remaining() >= 20 && meta.get() == 1);
        int tag = Byte.toUnsignedInt(meta.get());
        check(tag >= 1 && tag <= 4 && (tag >= 3) == (frame.payload.length == 0));
        int len = Short.toUnsignedInt(meta.getShort());
        long version = meta.getLong();
        long epoch = meta.getLong();
        check(version != 0 && epoch != 0 && len == meta.remaining());
        String key = StandardCharsets.UTF_8.newDecoder().decode(meta).toString();
        name(key);
        return new Row(h.topicHandle, h.subHandle, h.sourceOffset, version,
                h.correlation, epoch, Change.values()[tag - 1], key, frame.payload, 0, 0);
    }
}
