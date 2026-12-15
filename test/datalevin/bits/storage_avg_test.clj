(ns datalevin.bits.storage-avg-test
  (:require
   [clojure.test :refer [deftest is testing]]
   [datalevin.bits :as b]
   [datalevin.constants :as c])
  (:import
   [java.nio ByteBuffer ByteOrder]
   [java.util Arrays Date UUID]))

(defn- reference
  ^bytes [aid value vt ^ByteBuffer buffer]
  (b/indexable-bytes (b/indexable nil aid value vt c/g0) buffer))

(deftest fixed-width-storage-retains-ordered-index-bytes
  (doseq [order [ByteOrder/BIG_ENDIAN ByteOrder/LITTLE_ENDIAN]
          :let  [buffer (.order (ByteBuffer/allocate 520) order)]
          [vt values]
          {:db.type/long    [Long/MIN_VALUE -1 0 1 Long/MAX_VALUE (int 9)]
           :db.type/ref     [0 1 Long/MAX_VALUE]
           :db.type/double  [##-Inf -1.25 -0.0 0.0 Double/MIN_VALUE ##Inf]
           :db.type/float   [(float -1) (float -0.0) Float/MAX_VALUE]
           :db.type/boolean [true false]
           :db.type/instant [(Date. -1) (Date. 0)]
           :db.type/uuid    [(UUID. -1 0) (UUID. 1 -2)]}
          v (conj values :db.value/sysMin :db.value/sysMax)]
    (testing (str [order vt v])
      (let [aid      0x12345678
            actual   (b/encode-storage-avg aid v vt buffer nil)
            expected (reference aid v vt buffer)]
        (.putLong (.clear buffer) -1)
        (is (Arrays/equals expected ^bytes actual))
        (is (identical? order (.order buffer)))))))

(deftest string-storage-respects-utf8-boundaries-and-buffer-reuse
  (let [buffer (ByteBuffer/allocate 520)]
    (doseq [context [nil (object-array 1)]
            text    ["" "a\u0000z" "hello 😀" "é中" "\ud800" "\udc00"
                     (.repeat "a" 100) (.repeat "中" 100)
                     (.repeat "a" 101) (.repeat "a" 497)
                     (str (.repeat "a" 495) "é")
                     (str (.repeat "a" 496) "é") (.repeat "a" 498)]]
      (let [actual (b/encode-storage-avg 257 text :db.type/string
                                         buffer context)
            inline? (<= (alength (b/value-bytes text :db.type/string))
                        c/+val-bytes-wo-hdr+)]
        (b/encode-storage-avg 3 "replacement" :db.type/string buffer context)
        (if (and inline?
                 (or context (<= (count text) 100)))
          (is (Arrays/equals (reference 257 text :db.type/string buffer)
                             ^bytes actual))
          (is (nil? actual)))))
    (doseq [v [:db.value/sysMin :db.value/sysMax]]
      (is (nil? (b/encode-storage-avg 2 v :db.type/string buffer
                                      (object-array 1)))))))
