package com.github.jocull.raftcache.lib.data;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class GlobMatcherTest {

    @Test
    void starMatchesAnySequenceIncludingEmpty() {
        assertTrue(GlobMatcher.matches("*", "anything"));
        assertTrue(GlobMatcher.matches("*", ""));
        assertTrue(GlobMatcher.matches("user:*", "user:42"));
        assertTrue(GlobMatcher.matches("user:*", "user:"));
        assertFalse(GlobMatcher.matches("user:*", "admin:42"));
        assertTrue(GlobMatcher.matches("a*c", "abc"));
        assertTrue(GlobMatcher.matches("a*c", "ac"));
        assertFalse(GlobMatcher.matches("a*c", "ab"));
    }

    @Test
    void questionMarkMatchesExactlyOneCharacter() {
        assertTrue(GlobMatcher.matches("user:?", "user:1"));
        assertFalse(GlobMatcher.matches("user:?", "user:12"));
        assertFalse(GlobMatcher.matches("user:?", "user:"));
    }

    @Test
    void characterClassesAndNegation() {
        assertTrue(GlobMatcher.matches("[abc]x", "bx"));
        assertFalse(GlobMatcher.matches("[abc]x", "dx"));
        assertTrue(GlobMatcher.matches("user:[0-9]", "user:7"));
        assertFalse(GlobMatcher.matches("user:[0-9]", "user:x"));
        assertTrue(GlobMatcher.matches("user:[!0-9]", "user:x"));
        assertFalse(GlobMatcher.matches("user:[!0-9]", "user:7"));
        assertTrue(GlobMatcher.matches("user:[^0-9]", "user:x"));
    }

    @Test
    void backslashEscapesSpecialCharacters() {
        assertTrue(GlobMatcher.matches("a\\*c", "a*c"));
        assertFalse(GlobMatcher.matches("a\\*c", "abc"));
        assertTrue(GlobMatcher.matches("a\\?c", "a?c"));
    }

    @Test
    void unterminatedClassIsLiteralAndLiteralCharactersAreQuoted() {
        assertTrue(GlobMatcher.matches("a[c", "a[c"));
        assertFalse(GlobMatcher.matches("a[c", "ac"));
        assertTrue(GlobMatcher.matches("a.c", "a.c"));
        assertFalse(GlobMatcher.matches("a.c", "abc"));
    }
}
