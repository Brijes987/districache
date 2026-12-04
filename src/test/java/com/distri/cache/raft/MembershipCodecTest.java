package com.distri.cache.raft;

import static org.junit.jupiter.api.Assertions.*;

import java.util.Arrays;
import java.util.Map;
import org.junit.jupiter.api.Test;

/** The membership entry and the snapshot wrapper: round trips, and refusal of damaged bytes. */
class MembershipCodecTest {

    private static final Membership.Config CONFIG = new Membership.Config(Map.of(0, "10.0.0.1:7000", 3, "host-ü:7003", 7, ""));

    @Test
    void anEntryRoundTripsAndStartsWithTheMarker() {
        byte[] entry = CONFIG.encodeEntry();
        assertEquals(Membership.MARKER, entry[0]);
        assertTrue(Membership.isEntry(entry));
        assertEquals(CONFIG, Membership.decodeEntry(entry));
        assertFalse(Membership.isEntry(new byte[0]));
        assertFalse(Membership.isEntry("set a b".getBytes()));
    }

    @Test
    void damagedEntriesAreRefusedNotGuessedAt() {
        byte[] good = CONFIG.encodeEntry();
        assertThrows(IllegalStateException.class, () -> Membership.decodeEntry(Arrays.copyOf(good, good.length - 1)));
        assertThrows(IllegalStateException.class, () -> Membership.decodeEntry(Arrays.copyOf(good, good.length + 1)));
        assertThrows(IllegalStateException.class, () -> Membership.decodeEntry("plain".getBytes()));
        byte[] hugeCount = good.clone();
        hugeCount[1] = 0x7f;
        assertThrows(IllegalStateException.class, () -> Membership.decodeEntry(hugeCount));
        byte[] duplicate = new byte[] {Membership.MARKER, 0, 0, 0, 2, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0};
        assertThrows(IllegalStateException.class, () -> Membership.decodeEntry(duplicate));
    }

    @Test
    void withAndWithoutDoNotChangeTheOriginal() {
        Membership.Config bigger = CONFIG.with(9, "x");
        assertEquals(4, bigger.size());
        assertEquals(3, CONFIG.size());
        assertEquals(2, CONFIG.without(3).size());
        assertTrue(CONFIG.contains(3));
        assertThrows(UnsupportedOperationException.class, () -> CONFIG.members().put(1, "y"));
    }

    @Test
    void aWrappedSnapshotGivesBackTheMembershipAndTheStateBytesUntouched() {
        byte[] state = {1, 2, 3, 0, (byte) 0xC7, 9};
        Membership.Unwrapped u = Membership.unwrapSnapshot(Membership.wrapSnapshot(CONFIG, state));
        assertNotNull(u);
        assertEquals(CONFIG, u.config());
        assertArrayEquals(state, u.state());
        Membership.Unwrapped empty = Membership.unwrapSnapshot(Membership.wrapSnapshot(CONFIG, new byte[0]));
        assertEquals(0, empty.state().length);
    }

    @Test
    void aSnapshotFromBeforeMembershipExistedIsRecognisedAsUnwrapped() {
        assertNull(Membership.unwrapSnapshot(new byte[0]));
        assertNull(Membership.unwrapSnapshot("some old state machine bytes".getBytes()));
        assertNull(Membership.unwrapSnapshot(new byte[] {'R', 'A', 'F', 'T'}));
    }

    @Test
    void aWrappedSnapshotWithADamagedHeaderIsRefused() {
        byte[] wrapped = Membership.wrapSnapshot(CONFIG, new byte[] {5});
        byte[] cut = Arrays.copyOf(wrapped, 12);
        assertThrows(IllegalStateException.class, () -> Membership.unwrapSnapshot(cut));
    }
}
