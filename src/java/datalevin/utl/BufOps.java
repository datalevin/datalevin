package datalevin.utl;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.CharBuffer;
import java.nio.charset.CharsetEncoder;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;

public class BufOps {

    /** Test a nonempty literal without copying or consuming the buffer. */
    public static boolean contains(ByteBuffer src, int from, int end,
                                   byte[] literal) {
        int last = end - literal.length;
        for (int i = from; i <= last; i++) {
            if (src.get(i) != literal[0]) continue;
            int j = 1;
            while (j < literal.length && src.get(i + j) == literal[j]) j++;
            if (j == literal.length) return true;
        }
        return false;
    }

    /** Byte count for String.getBytes(UTF_8), including '?' for lone surrogates. */
    public static long utf8Length(String value) {
        long bytes = 0;
        for (int i = 0; i < value.length(); i++) {
            char ch = value.charAt(i);
            if (ch < 0x80) {
                bytes++;
            } else if (ch < 0x800) {
                bytes += 2;
            } else if (Character.isSurrogate(ch)) {
                if (Character.isHighSurrogate(ch) && i + 1 < value.length()
                        && Character.isLowSurrogate(value.charAt(i + 1))) {
                    bytes += 4;
                    i++;
                } else {
                    bytes++;
                }
            } else {
                bytes += 3;
            }
        }
        return bytes;
    }

    /** Request-owned UTF-8 scratch; uses the JDK array encoder and replacement rules. */
    public static final class Utf8Encoder {
        private CharBuffer chars;
        private CharsetEncoder encoder;

        /** Append a complete string within the byte budget, leaving position unchanged on overflow. */
        public boolean put(ByteBuffer target, String value, int maxBytes) {
            int available = Math.min(maxBytes, target.remaining());
            int length = value.length();
            if (length > available) return false;
            if (length <= 32 && ascii(value)) {
                // The JDK range copy is UTF-8 for this verified ASCII span.
                value.getBytes(0, length, target.array(),
                               target.arrayOffset() + target.position());
                target.position(target.position() + length);
                return true;
            }
            return putEncoded(target, value, available);
        }

        /** Encode after the caller has excluded a direct ASCII copy. */
        public boolean putEncoded(ByteBuffer target, String value,
                                  int maxBytes) {
            int length = value.length();
            int available = Math.min(maxBytes, target.remaining());
            if (length > available) return false;
            if (chars == null) {
                chars = CharBuffer.allocate(Math.max(64, length));
                encoder = StandardCharsets.UTF_8.newEncoder()
                        .onMalformedInput(CodingErrorAction.REPLACE)
                        .onUnmappableCharacter(CodingErrorAction.REPLACE);
            }
            if (length > chars.capacity()) {
                chars = CharBuffer.allocate(Math.max(length, chars.capacity() * 2));
            }
            chars.clear();
            chars.put(value).flip();
            encoder.reset();
            int start = target.position(), limit = target.limit();
            boolean complete = false;
            try {
                target.limit(start + available);
                complete = encoder.encode(chars, target, true).isUnderflow()
                        && encoder.flush(target).isUnderflow();
                return complete;
            } finally {
                target.limit(limit);
                if (!complete) target.position(start);
            }
        }
    }

    private static final VarHandle INTS = MethodHandles.byteArrayViewVarHandle(
        int[].class, ByteOrder.BIG_ENDIAN);
    private static final VarHandle LONGS = MethodHandles.byteArrayViewVarHandle(
        long[].class, ByteOrder.BIG_ENDIAN);

    private static byte[] frame(int aid, int size, byte separator,
                                byte nonGiant) {
        byte[] row = new byte[size + 6];
        INTS.set(row, 0, aid);
        row[size + 4] = separator;
        row[size + 5] = nonGiant;
        return row;
    }

    /** Store a typed eight-byte index payload in its final AVG array. */
    public static byte[] longAvg(int aid, byte header, long value,
                                 byte separator, byte nonGiant) {
        byte[] row = frame(aid, 9, separator, nonGiant);
        row[4] = header;
        LONGS.set(row, 5, value);
        return row;
    }

    private static boolean ascii(String value) {
        for (int i = 0; i < value.length(); i++) {
            if (value.charAt(i) >= 0x80) return false;
        }
        return true;
    }

    /**
     * Short strings always fit inline. Copy ASCII directly and let batches
     * reuse their UTF-8 scratch for other strings.
     */
    public static byte[] stringAvg(int aid, byte header, String value,
                                   byte separator, byte nonGiant,
                                   boolean batch) {
        int length = value.length();
        if (length > 100) return null;
        if (ascii(value)) {
            byte[] row = frame(aid, length + 1, separator, nonGiant);
            row[4] = header;
            value.getBytes(0, length, row, 5);
            return row;
        }
        if (batch) return null;
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        byte[] row = frame(aid, bytes.length + 1, separator, nonGiant);
        row[4] = header;
        System.arraycopy(bytes, 0, row, 5, bytes.length);
        return row;
    }

    /** Frame a settled Nippy payload as an owned, non-giant AVG row. */
    public static byte[] avgBytes(int aid, ByteBuffer payload,
                                  byte separator, byte nonGiant) {
        int size = payload.position();
        byte[] row = frame(aid, size, separator, nonGiant);
        System.arraycopy(payload.array(), payload.arrayOffset(), row, 4, size);
        return row;
    }

    public static int compareByteBuf(final ByteBuffer a, final ByteBuffer b) {
      if (a.equals(b)) {
        return 0;
      }

      final int minLength = Math.min(a.limit(), b.limit());
      final int minWords = minLength / Long.BYTES;

      // assume Big Endian (JVM default)
      for (int i = 0; i < minWords * Long.BYTES; i += Long.BYTES) {
        final long lw = a.getLong(i);
        final long rw = b.getLong(i);
        final int diff = Long.compareUnsigned(lw, rw);
        if (diff != 0) {
          return diff;
        }
      }

      for (int i = minWords * Long.BYTES; i < minLength; i++) {
        final int lw = Byte.toUnsignedInt(a.get(i));
        final int rw = Byte.toUnsignedInt(b.get(i));
        final int result = Integer.compareUnsigned(lw, rw);
        if (result != 0) {
          return result;
        }
      }

      return a.remaining() - b.remaining();
    }
}
