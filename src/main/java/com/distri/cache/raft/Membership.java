package com.distri.cache.raft;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

/**
 * The group's membership as Raft sees it: which servers vote, and for each an opaque text the layer above uses to reach
 * it (the Raft node never reads it). A change of membership travels in the log like any other entry, as a command that
 * starts with {@link #MARKER}; the state machine never sees these entries. See {@link RaftNode#addServer} and
 * {@link RaftNode#removeServer}.
 */
public final class Membership {

    /** First byte of every membership entry. When membership changes are on, ordinary commands must not start with it. */
    public static final byte MARKER = (byte) 0xC7;

    /** First bytes of a snapshot that carries the membership in force at its index, followed by the state machine's bytes. */
    private static final byte[] SNAPSHOT_MAGIC = {'R', 'A', 'F', 'T', 'C', 'F', 'G', '1'};

    private Membership() {}

    /** The voting servers: id to the opaque address text. Immutable. */
    public record Config(Map<Integer, String> members) {

        public Config {
            members = Collections.unmodifiableMap(new TreeMap<>(members));
        }

        public boolean contains(int id) {
            return members.containsKey(id);
        }

        public int size() {
            return members.size();
        }

        public Set<Integer> ids() {
            return members.keySet();
        }

        public Config with(int id, String info) {
            Map<Integer, String> copy = new TreeMap<>(members);
            copy.put(id, info);
            return new Config(copy);
        }

        public Config without(int id) {
            Map<Integer, String> copy = new TreeMap<>(members);
            copy.remove(id);
            return new Config(copy);
        }

        /** The body of a membership entry (starts with {@link #MARKER}). */
        public byte[] encodeEntry() {
            try {
                ByteArrayOutputStream bytes = new ByteArrayOutputStream();
                DataOutputStream out = new DataOutputStream(bytes);
                out.writeByte(MARKER);
                writeBody(out);
                return bytes.toByteArray();
            } catch (IOException e) {
                throw new IllegalStateException(e); // cannot happen: writing to memory
            }
        }

        private void writeBody(DataOutputStream out) throws IOException {
            out.writeInt(members.size());
            for (Map.Entry<Integer, String> e : members.entrySet()) {
                out.writeInt(e.getKey());
                byte[] info = e.getValue().getBytes(StandardCharsets.UTF_8);
                out.writeInt(info.length);
                out.write(info);
            }
        }
    }

    /** True if {@code command} is a membership entry. */
    public static boolean isEntry(byte[] command) {
        return command.length > 0 && command[0] == MARKER;
    }

    /** @throws IllegalStateException if the bytes are not a well-formed membership entry (corrupt log: stop rather than guess) */
    public static Config decodeEntry(byte[] command) {
        if (!isEntry(command)) {
            throw new IllegalStateException("not a membership entry");
        }
        try {
            DataInputStream in = new DataInputStream(new ByteArrayInputStream(command, 1, command.length - 1));
            Config config = readBody(in);
            if (in.available() != 0) {
                throw new IllegalStateException("trailing bytes in a membership entry");
            }
            return config;
        } catch (IOException e) {
            throw new IllegalStateException("malformed membership entry", e);
        }
    }

    private static Config readBody(DataInputStream in) throws IOException {
        int count = in.readInt();
        if (count < 0 || count > 1_000) {
            throw new IOException("bad member count " + count);
        }
        Map<Integer, String> members = new TreeMap<>();
        for (int i = 0; i < count; i++) {
            int id = in.readInt();
            int length = in.readInt();
            if (length < 0 || length > 4_096 || length > in.available()) {
                throw new IOException("bad member info length " + length);
            }
            byte[] info = new byte[length];
            in.readFully(info);
            if (members.put(id, new String(info, StandardCharsets.UTF_8)) != null) {
                throw new IOException("duplicate member " + id);
            }
        }
        return new Config(members);
    }

    /** A snapshot's membership and the state machine's own bytes. */
    public record Unwrapped(Config config, byte[] state) {}

    /** {@code state} preceded by the membership in force at the snapshot's index. */
    public static byte[] wrapSnapshot(Config config, byte[] state) {
        try {
            ByteArrayOutputStream bytes = new ByteArrayOutputStream(state.length + 64);
            DataOutputStream out = new DataOutputStream(bytes);
            out.write(SNAPSHOT_MAGIC);
            config.writeBody(out);
            out.write(state);
            return bytes.toByteArray();
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
    }

    /** The membership and state inside {@code wrapped}, or null if it does not start with the magic (a snapshot from before membership changes existed). */
    public static Unwrapped unwrapSnapshot(byte[] wrapped) {
        if (wrapped.length < SNAPSHOT_MAGIC.length) {
            return null;
        }
        for (int i = 0; i < SNAPSHOT_MAGIC.length; i++) {
            if (wrapped[i] != SNAPSHOT_MAGIC[i]) {
                return null;
            }
        }
        try {
            ByteArrayInputStream raw = new ByteArrayInputStream(wrapped, SNAPSHOT_MAGIC.length,
                    wrapped.length - SNAPSHOT_MAGIC.length);
            DataInputStream in = new DataInputStream(raw);
            Config config = readBody(in);
            int used = wrapped.length - SNAPSHOT_MAGIC.length - raw.available();
            byte[] state = java.util.Arrays.copyOfRange(wrapped, SNAPSHOT_MAGIC.length + used, wrapped.length);
            return new Unwrapped(config, state);
        } catch (IOException e) {
            throw new IllegalStateException("malformed membership header in a snapshot", e);
        }
    }
}
