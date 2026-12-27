/* Copyright (c) Huahai Yang. All rights reserved.
 * Distributed under the Eclipse Public License 2.0. */
package datalevin.utl;

import clojure.lang.ISeq;
import clojure.lang.PersistentTreeSet;
import java.util.AbstractSet;
import java.util.Comparator;
import java.util.Iterator;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.SortedSet;

/**
 * A transaction-local sorted index. Forks share immutable tree nodes, while
 * each resolver owns its root. Range views follow their owner's current root
 * so staging can remove old datoms through the parent until a range is empty.
 */
public final class ResolverIndex extends AbstractSet<Object>
        implements SortedSet<Object> {
    private final ResolverIndex owner;
    private final Object lower;
    private final Object upper;
    private PersistentTreeSet root;

    private ResolverIndex(PersistentTreeSet root) {
        this.owner = this;
        this.lower = this.upper = null;
        this.root = root;
    }

    private ResolverIndex(ResolverIndex owner, Object lower, Object upper) {
        this.owner = owner;
        this.lower = lower;
        this.upper = upper;
    }

    /** Snapshot a mutable input once, or share an existing resolver root. */
    public static ResolverIndex fork(SortedSet<?> source) {
        if (source instanceof ResolverIndex index && index.owner == index) {
            return new ResolverIndex(index.root);
        }
        Comparator<?> order = source.comparator();
        if (order == null) order = Comparator.naturalOrder();
        var copy = new ResolverIndex(PersistentTreeSet.create(order, null));
        copy.addAll(source);
        return copy;
    }

    @Override
    @SuppressWarnings("unchecked")
    public Comparator<Object> comparator() {
        return owner.root.comparator();
    }

    private boolean inRange(Object key) {
        return (lower == null || comparator().compare(key, lower) >= 0)
            && (upper == null || comparator().compare(key, upper) < 0);
    }

    @Override
    public boolean contains(Object key) {
        return inRange(key) && owner.root.contains(key);
    }

    @Override
    public boolean add(Object key) {
        Objects.requireNonNull(key);
        if (!inRange(key)) throw new IllegalArgumentException();
        var old = owner.root;
        owner.root = (PersistentTreeSet) old.cons(key);
        return owner.root != old;
    }

    @Override
    public boolean remove(Object key) {
        if (!inRange(key)) return false;
        var old = owner.root;
        owner.root = (PersistentTreeSet) old.disjoin(key);
        return owner.root != old;
    }

    @Override
    public void clear() {
        if (owner == this) root = (PersistentTreeSet) root.empty();
        else super.clear();
    }

    private ISeq start() {
        return lower == null ? owner.root.seq()
                             : owner.root.seqFrom(lower, true);
    }

    private boolean valid(ISeq seq) {
        return seq != null
            && (upper == null || comparator().compare(seq.first(), upper) < 0);
    }

    @Override
    public boolean isEmpty() {
        return owner == this ? root.count() == 0 : !valid(start());
    }

    @Override
    public int size() {
        if (owner == this) return root.count();
        int n = 0;
        for (ISeq s = start(); valid(s); s = s.next()) n++;
        return n;
    }

    @Override
    public Object first() {
        ISeq s = start();
        if (!valid(s)) throw new NoSuchElementException();
        return s.first();
    }

    @Override
    public Object last() {
        ISeq s = upper == null ? owner.root.rseq()
                              : owner.root.seqFrom(upper, false);
        if (s != null && upper != null
                && comparator().compare(s.first(), upper) == 0) s = s.next();
        if (s == null || !inRange(s.first())) {
            throw new NoSuchElementException();
        }
        return s.first();
    }

    @Override
    public Iterator<Object> iterator() {
        return new Iterator<>() {
            private ISeq next = start();
            private Object current;

            public boolean hasNext() { return valid(next); }

            public Object next() {
                if (!hasNext()) throw new NoSuchElementException();
                current = next.first();
                next = next.next();
                return current;
            }

            public void remove() {
                if (current == null) throw new IllegalStateException();
                ResolverIndex.this.remove(current);
                current = null;
            }
        };
    }

    @Override
    public SortedSet<Object> subSet(Object from, Object to) {
        if (!inRange(from) || comparator().compare(from, to) > 0
                || (upper != null && comparator().compare(to, upper) > 0)) {
            throw new IllegalArgumentException();
        }
        return new ResolverIndex(owner, from, to);
    }

    @Override
    public SortedSet<Object> headSet(Object to) {
        if ((lower != null && comparator().compare(to, lower) < 0)
                || (upper != null && comparator().compare(to, upper) > 0)) {
            throw new IllegalArgumentException();
        }
        return new ResolverIndex(owner, lower, to);
    }

    @Override
    public SortedSet<Object> tailSet(Object from) {
        if (!inRange(from)) throw new IllegalArgumentException();
        return new ResolverIndex(owner, from, upper);
    }
}
