package com.github.jocull.raftcache.cache;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.SortedMap;
import java.util.TreeMap;

/**
 * Binary encoding of log commands and their results: big-endian, length-prefixed, starting
 * with a format byte so the encoding can evolve. This is the state machine's internal format
 * (what sits in the Raft log and in snapshots); the client wire protocol is Phase 4's protobuf.
 */
public final class CacheCodec {
    static final byte FORMAT = 1;
    /** Upper bound on any length field, so a corrupt length cannot allocate gigabytes. */
    static final int MAX_LENGTH = 64 * 1024 * 1024;

    private static final byte REGISTER = 1;
    private static final byte TICK = 2;
    private static final byte PUT = 3;
    private static final byte DELETE = 4;
    private static final byte SET_LIMITS = 5;

    private CacheCodec() {
    }

    /** A command as it sits in the log: the proposing leader's clock reading, and the command. */
    public record Envelope(long stampMs, CacheCommand command) {
    }

    /** Thrown for bytes that are not a valid encoding. */
    public static final class MalformedException extends Exception {
        MalformedException(String message) {
            super(message);
        }
    }

    // region Commands

    public static byte[] encode(long stampMs, CacheCommand command) {
        final ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(bytes)) {
            out.writeByte(FORMAT);
            out.writeLong(stampMs);
            if (command instanceof CacheCommand.RegisterSession) {
                out.writeByte(REGISTER);
            } else if (command instanceof CacheCommand.Tick) {
                out.writeByte(TICK);
            } else if (command instanceof CacheCommand.Put p) {
                out.writeByte(PUT);
                out.writeLong(p.session());
                out.writeLong(p.seq());
                writeString(out, p.key());
                writeBytes(out, p.valueUnsafe());
                writeMetadata(out, p.metadata());
                out.writeLong(p.ttlMs());
                out.writeLong(p.ifVersion());
            } else if (command instanceof CacheCommand.SetLimits sl) {
                out.writeByte(SET_LIMITS);
                writeLimits(out, sl.limits());
            } else if (command instanceof CacheCommand.Delete d) {
                out.writeByte(DELETE);
                out.writeLong(d.session());
                out.writeLong(d.seq());
                writeString(out, d.key());
                out.writeLong(d.ifVersion());
            } else {
                throw new IllegalArgumentException("unknown command " + command);
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return bytes.toByteArray();
    }

    public static Envelope decode(byte[] data) throws MalformedException {
        try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(data))) {
            final byte format = in.readByte();
            if (format != FORMAT) {
                throw new MalformedException("unknown format " + format);
            }
            final long stamp = in.readLong();
            final byte tag = in.readByte();
            final CacheCommand command = switch (tag) {
                case REGISTER -> new CacheCommand.RegisterSession();
                case TICK -> new CacheCommand.Tick();
                case PUT -> new CacheCommand.Put(in.readLong(), in.readLong(), readString(in), readBytes(in),
                        readMetadata(in), in.readLong(), in.readLong());
                case DELETE -> new CacheCommand.Delete(in.readLong(), in.readLong(), readString(in), in.readLong());
                case SET_LIMITS -> new CacheCommand.SetLimits(readLimits(in));
                default -> throw new MalformedException("unknown command tag " + tag);
            };
            if (in.available() != 0) {
                throw new MalformedException(in.available() + " trailing bytes");
            }
            return new Envelope(stamp, command);
        } catch (EOFException e) {
            throw new MalformedException("truncated");
        } catch (IllegalArgumentException e) {
            throw new MalformedException("invalid field: " + e.getMessage());
        } catch (IOException e) {
            throw new MalformedException(e.toString());
        }
    }

    // endregion

    // region Results

    private static final byte R_REGISTERED = 1;
    private static final byte R_WRITTEN = 2;
    private static final byte R_DELETED = 3;
    private static final byte R_CONDITION = 4;
    private static final byte R_TOO_LARGE = 5;
    private static final byte R_EXPIRED = 6;
    private static final byte R_STALE = 7;
    private static final byte R_TICKED = 8;
    private static final byte R_INVALID = 9;
    private static final byte R_LIMITS_SET = 10;

    static void writeResult(DataOutputStream out, CacheResult r) throws IOException {
        if (r instanceof CacheResult.SessionRegistered s) {
            out.writeByte(R_REGISTERED);
            out.writeLong(s.sessionId());
        } else if (r instanceof CacheResult.Written w) {
            out.writeByte(R_WRITTEN);
            out.writeLong(w.version());
        } else if (r instanceof CacheResult.Deleted d) {
            out.writeByte(R_DELETED);
            out.writeBoolean(d.existed());
        } else if (r instanceof CacheResult.ConditionFailed c) {
            out.writeByte(R_CONDITION);
            out.writeLong(c.currentVersion());
        } else if (r instanceof CacheResult.TooLarge t) {
            out.writeByte(R_TOO_LARGE);
            out.writeLong(t.size());
            out.writeLong(t.limit());
        } else if (r instanceof CacheResult.SessionExpired) {
            out.writeByte(R_EXPIRED);
        } else if (r instanceof CacheResult.StaleRequest s) {
            out.writeByte(R_STALE);
            out.writeLong(s.latestSeq());
        } else if (r instanceof CacheResult.Ticked) {
            out.writeByte(R_TICKED);
        } else if (r instanceof CacheResult.LimitsSet) {
            out.writeByte(R_LIMITS_SET);
        } else if (r instanceof CacheResult.Invalid i) {
            out.writeByte(R_INVALID);
            writeString(out, i.reason());
        } else {
            throw new IllegalArgumentException("unknown result " + r);
        }
    }

    static CacheResult readResult(DataInputStream in) throws IOException, MalformedException {
        final byte tag = in.readByte();
        return switch (tag) {
            case R_REGISTERED -> new CacheResult.SessionRegistered(in.readLong());
            case R_WRITTEN -> new CacheResult.Written(in.readLong());
            case R_DELETED -> new CacheResult.Deleted(readBoolean(in));
            case R_CONDITION -> new CacheResult.ConditionFailed(in.readLong());
            case R_TOO_LARGE -> new CacheResult.TooLarge(in.readLong(), in.readLong());
            case R_EXPIRED -> new CacheResult.SessionExpired();
            case R_STALE -> new CacheResult.StaleRequest(in.readLong());
            case R_TICKED -> new CacheResult.Ticked();
            case R_INVALID -> new CacheResult.Invalid(readString(in));
            case R_LIMITS_SET -> new CacheResult.LimitsSet();
            default -> throw new MalformedException("unknown result tag " + tag);
        };
    }

    /** One result on its own, e.g. to compare replicas or send to a client. */
    public static byte[] encodeResult(CacheResult r) {
        final ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(bytes)) {
            writeResult(out, r);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return bytes.toByteArray();
    }

    // endregion

    // region Primitives

    static void writeLimits(DataOutputStream out, CacheLimits l) throws IOException {
        out.writeLong(l.maxBytes());
        out.writeLong(l.sessionTimeoutMs());
        out.writeInt(l.maxSessions());
        out.writeLong(l.maxClockStepMs());
    }

    static CacheLimits readLimits(DataInputStream in) throws IOException {
        return new CacheLimits(in.readLong(), in.readLong(), in.readInt(), in.readLong());
    }

    static void writeBytes(DataOutputStream out, byte[] b) throws IOException {
        out.writeInt(b.length);
        out.write(b);
    }

    static byte[] readBytes(DataInputStream in) throws IOException, MalformedException {
        final int len = in.readInt();
        if (len < 0 || len > MAX_LENGTH) {
            throw new MalformedException("bad length " + len);
        }
        final byte[] b = new byte[len];
        in.readFully(b);
        return b;
    }

    static void writeString(DataOutputStream out, String s) throws IOException {
        writeBytes(out, s.getBytes(StandardCharsets.UTF_8));
    }

    /** Strict UTF-8: malformed bytes are rejected, not replaced, so decoding is one-to-one. */
    static String readString(DataInputStream in) throws IOException, MalformedException {
        try {
            return StandardCharsets.UTF_8.newDecoder()
                    .onMalformedInput(CodingErrorAction.REPORT).onUnmappableCharacter(CodingErrorAction.REPORT)
                    .decode(ByteBuffer.wrap(readBytes(in))).toString();
        } catch (CharacterCodingException e) {
            throw new MalformedException("invalid UTF-8");
        }
    }

    /** Exactly 0 or 1, as DataOutputStream.writeBoolean writes it. */
    static boolean readBoolean(DataInputStream in) throws IOException, MalformedException {
        final byte b = in.readByte();
        if (b != 0 && b != 1) {
            throw new MalformedException("boolean byte " + b);
        }
        return b == 1;
    }

    static void writeMetadata(DataOutputStream out, SortedMap<String, String> metadata) throws IOException {
        out.writeInt(metadata.size());
        for (var e : metadata.entrySet()) {
            writeString(out, e.getKey());
            writeString(out, e.getValue());
        }
    }

    static SortedMap<String, String> readMetadata(DataInputStream in) throws IOException, MalformedException {
        final int n = in.readInt();
        if (n < 0 || n > MAX_LENGTH) {
            throw new MalformedException("bad metadata count " + n);
        }
        final TreeMap<String, String> m = new TreeMap<>();
        for (int i = 0; i < n; i++) {
            final String key = readString(in);
            if (!m.isEmpty() && key.compareTo(m.lastKey()) <= 0) {
                throw new MalformedException("metadata keys out of order or repeated");
            }
            m.put(key, readString(in));
        }
        return m;
    }

    // endregion
}
