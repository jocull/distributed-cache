package com.github.jocull.raftcache.core;

import java.util.ArrayList;
import java.util.List;

/** A {@link LogStore} held in memory. Lookups are O(1) by offset from the snapshot index. */
public final class InMemoryLogStore implements LogStore {
    private long snapshotIndex;
    private long snapshotTerm;
    private ArrayList<Entry> entries = new ArrayList<>();

    @Override
    public long snapshotIndex() {
        return snapshotIndex;
    }

    @Override
    public long snapshotTerm() {
        return snapshotTerm;
    }

    @Override
    public long lastIndex() {
        return snapshotIndex + entries.size();
    }

    @Override
    public long term(long index) {
        if (index == snapshotIndex) {
            return snapshotTerm;
        }
        return entry(index).term();
    }

    @Override
    public Entry entry(long index) {
        if (index <= snapshotIndex || index > lastIndex()) {
            throw new IndexOutOfBoundsException("index " + index + " outside (" + snapshotIndex + ", " + lastIndex() + "]");
        }
        return entries.get(offset(index));
    }

    @Override
    public List<Entry> entries(long from, long toInclusive) {
        if (from > toInclusive) {
            return List.of();
        }
        if (from <= snapshotIndex || toInclusive > lastIndex()) {
            throw new IndexOutOfBoundsException("range [" + from + ", " + toInclusive + "] outside ("
                    + snapshotIndex + ", " + lastIndex() + "]");
        }
        return List.copyOf(entries.subList(offset(from), offset(toInclusive) + 1));
    }

    @Override
    public void append(List<Entry> newEntries) {
        if (newEntries.isEmpty()) {
            return;
        }
        final long first = newEntries.get(0).index();
        if (first <= snapshotIndex || first > lastIndex() + 1) {
            throw new IllegalArgumentException("append at " + first + " outside (" + snapshotIndex + ", "
                    + (lastIndex() + 1) + "]");
        }
        for (int i = 1; i < newEntries.size(); i++) {
            if (newEntries.get(i).index() != first + i) {
                throw new IllegalArgumentException("entries are not contiguous at " + newEntries.get(i).index());
            }
        }
        if (first <= lastIndex()) {
            entries.subList(offset(first), entries.size()).clear();
        }
        entries.addAll(newEntries);
    }

    @Override
    public void truncateAfter(long index) {
        if (index < snapshotIndex || index > lastIndex()) {
            throw new IllegalArgumentException("truncate after " + index + " outside [" + snapshotIndex + ", "
                    + lastIndex() + "]");
        }
        entries.subList(offset(index + 1), entries.size()).clear();
    }

    @Override
    public void compact(long index) {
        if (index <= snapshotIndex) {
            return;
        }
        if (index > lastIndex()) {
            throw new IllegalArgumentException("compact " + index + " beyond last index " + lastIndex());
        }
        final long newTerm = term(index);
        entries = new ArrayList<>(entries.subList(offset(index + 1), entries.size()));
        snapshotIndex = index;
        snapshotTerm = newTerm;
    }

    @Override
    public void reset(long index, long term) {
        entries = new ArrayList<>();
        snapshotIndex = index;
        snapshotTerm = term;
    }

    private int offset(long index) {
        return (int) (index - snapshotIndex - 1);
    }
}
