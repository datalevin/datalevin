;; Run with the released engine. Opening through its public API could start
;; legacy WAL recovery while another process still owns the directory.
(require '[clojure.java.io :as io]
         '[datalevin.bits :as bits]
         '[datalevin.constants :as c])
(import '[datalevin.cpp BufVal Env Txn Util]
        '[datalevin.dtlvnative DTLV])

(defn dbi [^Txn txn ^String name]
  (let [id (int-array 1)
        rc (DTLV/mdb_dbi_open (.get txn) name 0 id)]
    (when-not (= rc DTLV/MDB_NOTFOUND)
      (Util/checkRc rc)
      (aget id 0))))

(defn entry [^Txn txn id key type value?]
  (with-open [k (BufVal. 511)
              v (BufVal. 0)]
    (let [buf (.inBuf k)]
      (bits/put-buffer (.clear buf) key type)
      (.flip buf)
      (.reset k))
    (let [rc (DTLV/mdb_get (.get txn) id (.ptr k) (.ptr v))]
      (when-not (= rc DTLV/MDB_NOTFOUND)
        (Util/checkRc rc)
        (if value? (bits/read-buffer (.outBuf v) :data) true)))))

(let [dir (first *command-line-args*)
      env (Env/create dir (* 1048576 (c/pick-mapsize (io/file dir "data.mdb")))
                      c/*max-readers* c/*max-dbs* DTLV/MDB_RDONLY)]
  (try
    (let [txn (Txn/createReadOnly env)]
      (try
        (let [info (dbi txn c/kv-info)
              opts (dbi txn c/opts)]
          (println
            (boolean
              (or (when info
                    (or (some #(entry txn info % :keyword false)
                              [:wal/local-payload-lsn :wal/marker-a
                               :wal/marker-b :wal/snapshot-current-lsn])
                        (entry txn info :wal? :data true)
                        (entry txn info :wal? :keyword true)))
                  (when opts (entry txn opts :wal? :attr true))))))
        (finally (.close txn))))
    (finally (.close env))))
