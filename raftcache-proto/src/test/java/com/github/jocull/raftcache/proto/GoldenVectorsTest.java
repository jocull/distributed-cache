package com.github.jocull.raftcache.proto;

import com.github.jocull.raftcache.proto.client.v1.DeleteRequest;
import com.github.jocull.raftcache.proto.client.v1.DeleteResponse;
import com.github.jocull.raftcache.proto.client.v1.ErrorDetail;
import com.github.jocull.raftcache.proto.client.v1.GetRequest;
import com.github.jocull.raftcache.proto.client.v1.GetResponse;
import com.github.jocull.raftcache.proto.client.v1.PutRequest;
import com.github.jocull.raftcache.proto.client.v1.PutResponse;
import com.github.jocull.raftcache.proto.client.v1.RegisterSessionResponse;
import com.github.jocull.raftcache.proto.peer.v1.PeerFrame;
import com.google.protobuf.CodedOutputStream;
import com.google.protobuf.Message;
import com.google.protobuf.TextFormat;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestFactory;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import java.util.zip.CRC32C;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Golden vectors: each {@code golden/NAME.textproto} states a message in protobuf text format
 * and {@code golden/NAME.bin} holds its encoding. Every implementation, in any language, must
 * decode each .bin to exactly the message its .textproto describes; that is what pins the wire
 * format across languages and versions. Java additionally checks that encoding the message
 * reproduces the bytes (deterministic serialization).
 *
 * <p>Adding a vector: write the .textproto, then run with {@code -Dgolden.write=true} to create
 * its .bin. Existing .bin files are never rewritten: a change to one is a wire format change.
 */
class GoldenVectorsTest {
    private static final Path DIR = Path.of("src", "test", "resources", "golden");
    private static final Map<String, Supplier<Message.Builder>> TYPES = new TreeMap<>(Map.of(
            "raftcache.peer.v1.PeerFrame", PeerFrame::newBuilder,
            "raftcache.client.v1.GetRequest", GetRequest::newBuilder,
            "raftcache.client.v1.GetResponse", GetResponse::newBuilder,
            "raftcache.client.v1.PutRequest", PutRequest::newBuilder,
            "raftcache.client.v1.PutResponse", PutResponse::newBuilder,
            "raftcache.client.v1.DeleteRequest", DeleteRequest::newBuilder,
            "raftcache.client.v1.DeleteResponse", DeleteResponse::newBuilder,
            "raftcache.client.v1.RegisterSessionResponse", RegisterSessionResponse::newBuilder,
            "raftcache.client.v1.ErrorDetail", ErrorDetail::newBuilder));

    @TestFactory
    Stream<DynamicTest> everyVectorDecodesToItsTextAndEncodesToItsBytes() throws IOException {
        return names().stream().map(name -> DynamicTest.dynamicTest(name, () -> check(name)));
    }

    private static void check(String name) throws IOException {
        final String text = Files.readString(DIR.resolve(name + ".textproto"), StandardCharsets.UTF_8);
        final String header = text.lines().findFirst().orElseThrow();
        assertTrue(header.startsWith("# proto-message: "), name + ": first line must name the message type");
        final Supplier<Message.Builder> type = TYPES.get(header.substring("# proto-message: ".length()).trim());
        assertTrue(type != null, name + ": unknown message type " + header);

        final Message.Builder builder = type.get();
        TextFormat.getParser().merge(text, builder);
        final Message expected = builder.build();
        final byte[] encoded = deterministic(expected);

        final Path bin = DIR.resolve(name + ".bin");
        if (!Files.exists(bin)) {
            assertTrue(Boolean.getBoolean("golden.write"), name + ".bin is missing; run with -Dgolden.write=true");
            Files.write(bin, encoded);
        }
        final byte[] golden = Files.readAllBytes(bin);
        final Message decoded = type.get().mergeFrom(golden).build();
        assertEquals(expected, decoded, name + ": decoding the golden bytes");
        assertArrayEquals(golden, encoded, name + ": encoding must reproduce the golden bytes");
    }

    private static byte[] deterministic(Message m) throws IOException {
        final ByteArrayOutputStream out = new ByteArrayOutputStream();
        final CodedOutputStream cos = CodedOutputStream.newInstance(out);
        cos.useDeterministicSerialization();
        m.writeTo(cos);
        cos.flush();
        return out.toByteArray();
    }

    private static List<String> names() throws IOException {
        try (Stream<Path> files = Files.list(DIR)) {
            return files.map(p -> p.getFileName().toString()).filter(f -> f.endsWith(".textproto"))
                    .map(f -> f.substring(0, f.length() - ".textproto".length())).sorted().collect(Collectors.toList());
        }
    }

    @Test
    void everyBinaryHasItsText() throws IOException {
        final List<String> names = names();
        assertFalse(names.isEmpty());
        try (Stream<Path> files = Files.list(DIR)) {
            files.map(p -> p.getFileName().toString()).filter(f -> f.endsWith(".bin"))
                    .forEach(f -> assertTrue(names.contains(f.substring(0, f.length() - 4)), f + " has no .textproto"));
        }
    }

    /** The snapshot vector's checksum is the real CRC32C of its 10-byte snapshot, "abcdefghij". */
    @Test
    void snapshotVectorChecksumIsCrc32cOfItsData() throws IOException {
        final CRC32C crc = new CRC32C();
        crc.update("abcdefghij".getBytes(StandardCharsets.US_ASCII));
        final String text = Files.readString(DIR.resolve("peer_install_snapshot.textproto"));
        assertTrue(text.contains("checksum: " + (int) crc.getValue() + " "), "expected checksum " + (int) crc.getValue());
    }
}
