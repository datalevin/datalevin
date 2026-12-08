(ns datalevin-tpcc.sqlite
  "TPC-C-derived benchmark against SQLite.

  Loads the same generated data set as the Datalevin driver into a SQLite file
  and runs the same transaction mix and invariants. Results include the embedded
  execution model and the driver serialization described in the README."
  (:require
   [clojure.java.io :as io]
   [clojure.string :as s]
   [datalevin-tpcc.runner :as runner]
   [datalevin-tpcc.common :as c]
   [datalevin-tpcc.check :as check]
   [datalevin-tpcc.generate :as g])
  (:import
   [java.sql Connection DriverManager PreparedStatement ResultSet Types]
   [java.time Instant]
   [java.util Random]))

;; ---------------------------------------------------------------------------
;; JDBC helpers

(defn- bind!
  "Bind a single value to a JDBC parameter, using the value's runtime type."
  [^PreparedStatement ps idx v]
  (let [i (int idx)]
    (cond
      (nil? v)              (.setNull ps i Types/NULL)
      (instance? String v)  (.setString ps i ^String v)
      (instance? Double v)  (.setDouble ps i (double v))
      (instance? Long v)    (.setLong ps i (long v))
      (instance? Integer v) (.setLong ps i (long v))
      (number? v)           (.setDouble ps i (double v))
      :else                 (.setString ps i (str v)))))

(defn- row->vec
  [^ResultSet rs]
  (let [n (.getColumnCount (.getMetaData rs))]
    (mapv (fn [i] (.getObject rs (int i))) (range 1 (inc n)))))

(defn- q1
  "Run a query and return the first row as a vector, or nil."
  [^Connection conn ^String sql & params]
  (with-open [ps (.prepareStatement conn sql)]
    (doseq [[i p] (map-indexed vector params)]
      (bind! ps (inc i) p))
    (with-open [rs (.executeQuery ps)]
      (when (.next rs)
        (row->vec rs)))))

(defn- qall
  "Run a query and return every row as a vector."
  [^Connection conn ^String sql & params]
  (with-open [ps (.prepareStatement conn sql)]
    (doseq [[i p] (map-indexed vector params)]
      (bind! ps (inc i) p))
    (with-open [rs (.executeQuery ps)]
      (loop [acc (transient [])]
        (if (.next rs)
          (recur (conj! acc (row->vec rs)))
          (persistent! acc))))))

(defn- exec!
  [^Connection conn ^String sql & params]
  (with-open [ps (.prepareStatement conn sql)]
    (doseq [[i p] (map-indexed vector params)]
      (bind! ps (inc i) p))
    (.executeUpdate ps)))

;; ---------------------------------------------------------------------------
;; Loader

(defn- insert-sql
  [table columns]
  (str "INSERT INTO " table " (" (s/join ", " columns) ") VALUES ("
       (s/join ", " (repeat (count columns) "?")) ")"))

(defn- set-param!
  [^PreparedStatement ps idx t v]
  (let [i (int idx)]
    (if (nil? v)
      (.setNull ps i (int (case t :long Types/INTEGER :double Types/REAL
                                Types/VARCHAR)))
      (case t
        :long   (.setLong ps i (long v))
        :double (.setDouble ps i (double v))
        :string (.setString ps i (str v))))))

(defn- load-table!
  [^Connection conn table rows]
  (let [{:keys [columns types]} (c/table-specs table)
        cnt                     (atom 0)
        t0                      (System/nanoTime)]
    (with-open [ps (.prepareStatement conn (insert-sql table columns))]
      (doseq [row rows]
        (dotimes [i (count columns)]
          (set-param! ps (inc i) (nth types i) (nth row i)))
        (.addBatch ps)
        (swap! cnt inc)
        (when (zero? (mod @cnt 10000))
          (.executeBatch ps)))
      (.executeBatch ps))
    (println (format "  %-10s %9d rows  %6.2fs" table @cnt
                     (/ (- (System/nanoTime) t0) 1.0e9)))))

(defn- exec-schema!
  [^Connection conn]
  (let [sql (-> (slurp (io/file (c/data-dir) "schema-sqlite.sql"))
                (s/replace #"(?m)--[^\n]*" "")
                (s/split #";"))]
    (with-open [st (.createStatement conn)]
      (doseq [stmt sql
              :let [stmt (s/trim stmt)]
              :when (seq stmt)]
        (.execute st ^String stmt)))))

(defn db
  "Load a fresh TPC-C-derived SQLite database.

  Options:
    :path        database file (default \"sqlite.db\")
    :warehouses  number of warehouses (default 1)
    :seed        population seed (default 42)"
  [{:keys [path warehouses seed] :or {path "sqlite.db" warehouses 1 seed 42}}]
  (println (format "Generating TPC-C data: %d warehouse(s), seed %d"
                   warehouses seed))
  (let [db-file (io/file (c/local-path path))
        rows    (g/population-rows seed warehouses)]
    (when (.exists db-file)
      (println "Removing existing database at" (.getPath db-file))
      (.delete db-file))
    (let [t0 (System/nanoTime)]
      (with-open [conn (DriverManager/getConnection
                        (str "jdbc:sqlite:" (.getPath db-file)))]
        (.setAutoCommit conn false)
        (exec-schema! conn)
        (doseq [table c/table-order]
          (load-table! conn table (get rows table)))
        (.commit conn))
      (println (format "Load time: %.2fs"
                       (/ (- (System/nanoTime) t0) 1.0e9)))))
  (println "Done. SQLite database created.")
  (shutdown-agents)
  (System/exit 0))

;; ---------------------------------------------------------------------------
;; Transactions

(defn- now-str [] (str (Instant/now)))

(defn new-order!
  [^Connection conn {:keys [w d c ol]}]
  (.setAutoCommit conn false)
  (try
    (let [w-tax     (double (first (q1 conn
                                       (clojure.core/str
                                         "SELECT w_tax FROM warehouse WHERE "
                                         "w_id = ?")
                                       w)))
          drow      (q1 conn
                        (clojure.core/str
                          "SELECT d_tax, d_next_o_id FROM district WHERE "
                          "d_w_id = ? AND d_id = ?")
                        w d)
          _         (when (nil? drow)
                      (throw (ex-info "No such district" {:w w :d d})))
          d-tax     (double (nth drow 0))
          o-id      (long (nth drow 1))
          [c-disc c-last c-credit]
          (q1
            conn (clojure.core/str
                   "SELECT c_discount, c_last, c_credit FROM customer WHERE "
                   "c_w_id = ? AND c_d_id = ? AND c_id = ?")
            w d c)
          entry     (now-str)
          all-local (long (if (every? #(= w (:supply-w %)) ol) 1 0))]
      (exec! conn
             "UPDATE district SET d_next_o_id = ? WHERE d_w_id = ? AND d_id = ?"
             (inc o-id) w d)
      (exec! conn
             (clojure.core/str
               "INSERT INTO orders (o_id, o_d_id, o_w_id, o_c_id, "
               "o_entry_d, o_carrier_id, o_ol_cnt, o_all_local) VALUES (?, ?"
               ", ?, ?, ?, ?, ?, ?)")
             o-id d w c entry nil (count ol) all-local)
      (exec! conn
             (clojure.core/str
               "INSERT INTO new_order (no_o_id, no_d_id, no_w_id) VALUES "
               "(?, ?, ?)")
             o-id d w)
      ;; Process and write each valid line before looking up the next item,
      ;; including when the final item will require a rollback (TPC-C 2.4.2.3).
      (loop [lines   (seq ol)
             number  1
             results []]
        (if-let [{:keys [i-id supply-w qty]} (first lines)]
          (if-let [[price item-name item-data]
                   (q1 conn
                       "SELECT i_price, i_name, i_data FROM item WHERE i_id = ?"
                       i-id)]
            (let [[dist-info stock-data & srow]
                  (q1 conn
                      (str "SELECT " (c/stock-dist-column d)
                           (clojure.core/str
                             ", s_data, s_quantity, s_ytd, s_order_cnt, "
                             "s_remote_cnt FROM stock WHERE s_w_id = ? AND s"
                             "_i_id = ?"))
                      supply-w i-id)
                  [quantity ytd ocnt rcnt]
                  (c/stock-after-lines srow [qty] (not= supply-w w))
                  result (c/new-order-line-result
                          number i-id supply-w qty item-name (first srow) price
                           item-data stock-data)]
              (exec! conn
                     (clojure.core/str
                       "UPDATE stock SET s_quantity = ?, s_ytd = ?, "
                       "s_order_cnt = ?, s_remote_cnt = ? WHERE s_w_id = ? A"
                       "ND s_i_id = ?")
                     quantity ytd ocnt rcnt supply-w i-id)
              (exec! conn
                     (clojure.core/str
                       "INSERT INTO order_line (ol_o_id, ol_d_id, ol_w_id, o"
                       "l_number, ol_i_id, ol_supply_w_id, ol_delivery_d, "
                       "ol_quantity, ol_amount, ol_dist_info) VALUES (?, ?, "
                       "?, ?, ?, ?, ?, ?, ?, ?)")
                     o-id d w number i-id supply-w nil qty
                     (:amount result) dist-info)
              (recur (next lines) (inc number) (conj results result)))
            (do
              (.rollback conn)
              (c/new-order-rollback-result w d c o-id i-id c-last c-credit)))
          (let [result (c/new-order-result w d c o-id entry c-last c-credit
                                           c-disc w-tax d-tax results)]
            (.commit conn)
            result))))
    (catch Exception e
      (try (.rollback conn) (catch Exception _))
      (throw e))
    (finally
      (.setAutoCommit conn true))))

(defn- customer-by-name
  [^Connection conn w d last-name]
  (first (c/middle-customer
          (qall conn
                (clojure.core/str
                  "SELECT c_id FROM customer WHERE c_w_id = ? AND c_d_id = ?"
                  " AND c_last = ? ORDER BY c_first, c_id")
                w d last-name))))

(defn payment!
  [^Connection conn {:keys [w d c c-w c-d last-name amount by-name?]}]
  (.setAutoCommit conn false)
  (try
    (let [c-w  (or c-w w)
          c-d  (or c-d d)
          [w-ytd & warehouse]
          (q1
            conn (clojure.core/str
                   "SELECT w_ytd, w_name, w_street_1, w_street_2, w_city, "
                   "w_state, w_zip FROM warehouse WHERE w_id = ?") w)
          [d-ytd & district]
          (q1
            conn (clojure.core/str
                   "SELECT d_ytd, d_name, d_street_1, d_street_2, d_city, "
                   "d_state, d_zip FROM district WHERE d_w_id = ? AND d_id ="
                   " ?") w d)
          c-id (if by-name? (customer-by-name conn c-w c-d last-name) c)
          row  (when c-id
                 (q1
                   conn (clojure.core/str
                          "SELECT c_id, c_first, c_middle, c_last, "
                          "c_street_1, c_street_2, c_city, c_state, c_zip, "
                          "c_phone, c_since, c_credit, c_credit_lim, "
                          "c_discount, c_balance, c_ytd_payment, "
                          "c_payment_cnt FROM customer WHERE c_w_id = ? AND c"
                          "_d_id = ? AND c_id = ?")
                   c-w c-d c-id))]
      (if-not row
        (do (.rollback conn)
            {:type :payment :status :no-customer :w w :d d})
        (let [customer (zipmap c/payment-customer-fields row)
              c-id     (long (:id customer))
              date     (now-str)
              new-data (when (= "BC" (:credit customer))
                         (c/bad-credit-data
                          c-id c-d c-w d w amount
                          (first
                            (q1
                              conn (clojure.core/str
                                     "SELECT c_data FROM customer WHERE "
                                     "c_w_id = ? AND c_d_id = ? AND c_id = ?")
                              c-w c-d c-id))))]
          (exec! conn "UPDATE warehouse SET w_ytd = ? WHERE w_id = ?"
                 (+ (double w-ytd) (double amount)) w)
          (exec! conn
                 "UPDATE district SET d_ytd = ? WHERE d_w_id = ? AND d_id = ?"
                 (+ (double d-ytd) (double amount)) w d)
          (exec! conn
                 (clojure.core/str
                   "UPDATE customer SET c_balance = ?, c_ytd_payment = ?, "
                   "c_payment_cnt = ? WHERE c_w_id = ? AND c_d_id = ? AND "
                   "c_id = ?")
                 (- (double (:balance customer)) (double amount))
                 (+ (double (:ytd-payment customer)) (double amount))
                 (inc (long (:payment-cnt customer))) c-w c-d c-id)
          (when new-data
            (exec!
              conn (clojure.core/str
                     "UPDATE customer SET c_data = ? WHERE c_w_id = ? AND "
                     "c_d_id = ? AND c_id = ?")
              new-data c-w c-d c-id))
          (exec! conn
                 (clojure.core/str
                   "INSERT INTO history (h_c_id, h_c_d_id, h_c_w_id, "
                   "h_d_id, h_w_id, h_date, h_amount, h_data) VALUES (?, ?, "
                   "?, ?, ?, ?, ?, ?)")
                 c-id c-d c-w d w date (double amount)
                 (c/payment-history-data (first warehouse) (first district)))
          (.commit conn)
          (c/payment-result w d c-w c-d amount date
                            (zipmap c/payment-location-fields warehouse)
                            (zipmap c/payment-location-fields district)
                            customer new-data))))
    (catch Exception e
      (try (.rollback conn) (catch Exception _))
      (throw e))
    (finally (.setAutoCommit conn true))))

(defn- order-status-tx!
  [^Connection conn {:keys [w d c last-name by-name?]}]
  (let [cust (if by-name?
               (c/middle-customer
                (qall conn
                      (clojure.core/str
                        "SELECT c_id, c_balance, c_first, c_middle, c_last F"
                        "ROM customer WHERE c_w_id = ? AND c_d_id = ? AND "
                        "c_last = ? ORDER BY c_first, c_id")
                      w d last-name))
               (q1 conn
                   (clojure.core/str
                     "SELECT c_id, c_balance, c_first, c_middle, c_last "
                     "FROM customer WHERE c_w_id = ? AND c_d_id = ? AND "
                     "c_id = ?")
                   w d c))]
    (if (nil? cust)
      {:type :order-status :status :no-customer}
      (let [orow (q1 conn
                     (clojure.core/str
                       "SELECT o_id, o_entry_d, o_carrier_id FROM orders "
                       "WHERE o_w_id = ? AND o_d_id = ? AND o_c_id = ? "
                       "ORDER BY o_id DESC LIMIT 1")
                     w d (first cust))]
        (if orow
          (let [o-id  (long (first orow))
                lines (qall conn
                            (clojure.core/str
                              "SELECT ol_number, ol_i_id, ol_supply_w_id, "
                              "ol_quantity, ol_amount, ol_delivery_d FROM "
                              "order_line WHERE ol_w_id = ? AND ol_d_id = ? "
                              "AND ol_o_id = ? ORDER BY ol_number")
                            w d o-id)]
            (c/order-status-result cust orow lines))
          {:type :order-status :status :no-order})))))

(defn order-status! [^Connection conn input]
  (.setAutoCommit conn false)
  (try
    (let [result (order-status-tx! conn input)]
      (.commit conn)
      result)
    (catch Exception e
      (try (.rollback conn) (catch Exception _))
      (throw e))
    (finally (.setAutoCommit conn true))))

(defn delivery!
  [^Connection conn {:keys [w carrier]}]
  (.setAutoCommit conn false)
  (try
    (let [dids  (mapv (fn [row] (long (first row)))
                      (qall conn
                            (clojure.core/str
                              "SELECT d_id FROM district WHERE d_w_id = ? "
                              "ORDER BY d_id")
                            w))
          plans (vec (for [did dids
                           :let [no (first (q1 conn
                                               (clojure.core/str
                                                 "SELECT MIN(no_o_id) FROM n"
                                                 "ew_order WHERE no_w_id = ?"
                                                 " AND no_d_id = ?")
                                               w did))]
                           :when no]
                       [did (long no)]))]
      (if (empty? plans)
        (do
          (.commit conn)
          {:type :delivery :status :ok :delivered 0})
        (let [now (now-str)]
          (doseq [[did no] plans]
            (exec! conn
                   (clojure.core/str
                     "DELETE FROM new_order WHERE no_w_id = ? AND no_d_id = "
                     "? AND no_o_id = ?")
                   w did no)
            (exec! conn
                   (clojure.core/str
                     "UPDATE orders SET o_carrier_id = ? WHERE o_w_id = ? "
                     "AND o_d_id = ? AND o_id = ?")
                   carrier w did no)
            (exec! conn
                   (clojure.core/str
                     "UPDATE order_line SET ol_delivery_d = ? WHERE ol_w_id "
                     "= ? AND ol_d_id = ? AND ol_o_id = ?")
                   now w did no)
            (let [total (double (first (q1 conn
                                           (clojure.core/str
                                             "SELECT COALESCE(SUM(ol_amount)"
                                             ", 0) FROM order_line WHERE "
                                             "ol_w_id = ? AND ol_d_id = ? "
                                             "AND ol_o_id = ?")
                                           w did no)))
                  c-id  (long (first (q1 conn
                                         (clojure.core/str
                                           "SELECT o_c_id FROM orders WHERE "
                                           "o_w_id = ? AND o_d_id = ? AND "
                                           "o_id = ?")
                                         w did no)))
                  crow  (q1 conn
                            (clojure.core/str
                              "SELECT c_balance, c_delivery_cnt FROM "
                              "customer WHERE c_w_id = ? AND c_d_id = ? AND "
                              "c_id = ?")
                            w did c-id)
                  c-bal (double (nth crow 0))
                  c-dc  (long (nth crow 1))]
              (exec! conn
                     (clojure.core/str
                       "UPDATE customer SET c_balance = ?, c_delivery_cnt = "
                       "? WHERE c_w_id = ? AND c_d_id = ? AND c_id = ?")
                     (+ c-bal total) (inc c-dc) w did c-id)))
          (.commit conn)
          {:type :delivery :status :ok :delivered (count plans)})))
    (catch Exception e
      (try (.rollback conn) (catch Exception _))
      (throw e))
    (finally
      (.setAutoCommit conn true))))

(defn stock-level!
  [^Connection conn {:keys [w d threshold]}]
  (let [next-id (long (first (q1 conn
                                 (clojure.core/str
                                   "SELECT d_next_o_id FROM district WHERE d"
                                   "_w_id = ? AND d_id = ?")
                                 w d)))
        ;; TPC-C 2.8: examine the last 20 orders, [d_next_o_id - 20,
        ;; d_next_o_id), including orders already delivered.
        low     (long (first
                       (q1 conn
                           (clojure.core/str
                             "SELECT COUNT(DISTINCT s.s_i_id) FROM stock s W"
                             "HERE s.s_w_id = ? AND s.s_quantity < ? AND "
                             "s.s_i_id IN (SELECT ol.ol_i_id FROM "
                             "order_line ol WHERE ol.ol_w_id = ? AND "
                             "ol.ol_d_id = ? AND ol.ol_o_id >= ? AND "
                             "ol.ol_o_id < ?)")
                           w threshold w d (- next-id 20) next-id)))]
    {:type :stock-level :status :ok :low-stock low}))

;; ---------------------------------------------------------------------------
;; Verification helpers

(defn- district-next-o-id [^Connection conn w d]
  (long (first (q1 conn
                   (clojure.core/str
                     "SELECT d_next_o_id FROM district WHERE d_w_id = ? AND "
                     "d_id = ?")
                   w d))))

(defn- order-count [^Connection conn w d]
  (long (first (q1 conn
                   "SELECT COUNT(*) FROM orders WHERE o_w_id = ? AND o_d_id = ?"
                   w d))))

;; ---------------------------------------------------------------------------
;; Driver

(defn- rint ^long [^Random r ^long lo ^long hi]
  (+ lo (.nextInt r (inc (- hi lo)))))

(defn- pick-type ^clojure.lang.Keyword [^Random r]
  (let [x (rint r 1 100)]
    (cond
      (<= x 45)  :new-order
      (<= x 88)  :payment
      (<= x 92)  :order-status
      (<= x 96)  :delivery
      :else      :stock-level)))

(defn- gen-input [r opts type]
  (g/gen-input r opts type))

(defn- do-txn
  "Run one transaction. The caller generates `input` and owns the timing so
  that the measured latency includes waiting for the SQLite writer lock but
  excludes input generation, matching the other backends."
  [conn input type]
  (case type
    :new-order    (new-order! conn input)
    :payment      (payment! conn input)
    :order-status (order-status! conn input)
    :delivery     (delivery! conn input)
    :stock-level  (stock-level! conn input)))

(defn- open-conn
  "A fresh connection for one terminal. Each terminal must own its connection:
  sharing one connection lets a failed transaction roll back another terminal's
  work."
  ^java.sql.Connection [path]
  (let [cfg  (doto (org.sqlite.SQLiteConfig.)
               (.setBusyTimeout 60000)
               (.setSynchronous org.sqlite.SQLiteConfig$SynchronousMode/FULL)
               (.setPragma org.sqlite.SQLiteConfig$Pragma/FULL_SYNC "false")
               ;; Take the write lock when the transaction starts, before any
               ;; read, so a later write cannot fail with BUSY_SNAPSHOT.
               (.setTransactionMode
                org.sqlite.SQLiteConfig$TransactionMode/IMMEDIATE))
        conn (DriverManager/getConnection
              (str "jdbc:sqlite:" (.getPath (io/file (c/local-path path))))
              (.toProperties cfg))]
    (try
      (check/sql-schema! conn :sqlite qall)
      conn
      (catch Throwable error (.close conn) (throw error)))))

(defn- enable-wal!
  "WAL is a persistent database property and must be set before other
  connections open the file."
  [path]
  (with-open [conn (DriverManager/getConnection
                    (str "jdbc:sqlite:"
                         (.getPath (io/file (c/local-path path)))))]
    (with-open [stmt (.createStatement conn)]
      (.execute stmt "PRAGMA journal_mode=WAL")
      (.execute stmt "PRAGMA busy_timeout=60000"))))

(defn bench
  "Run SQLite WAL with one warmed connection per terminal. Native IMMEDIATE
  transactions serialize writers; there is no driver-wide transaction lock.
  :warmup is per terminal and :txns is the total measured count."
  ([opts] (bench opts {}))
  ([{:keys [path] :or {path "sqlite.db"} :as opts} dependencies]
   (let [open     (or (:open-conn dependencies) open-conn)
         transact (or (:do-txn dependencies) do-txn)
         generate (or (:gen-input dependencies) gen-input)]
     ((or (:enable-wal! dependencies) enable-wal!) path)
     (runner/bench opts
       (merge {:pick-type pick-type :close-conn #(.close ^Connection %)
               :district-next-o-id district-next-o-id :order-count order-count
               :payment-state #(check/sql-payment-state % qall)
               :payment-errors check/payment-errors}
              dependencies
              {:open-conn #(open path)
               :do-txn (fn [conn rng options type]
                         (let [input  (generate rng options type)
                               t0     (System/nanoTime)
                               result (transact conn input type)]
                           [type input result (/ (- (System/nanoTime) t0)
                                                 1e6)]))})))))

(defn -main [& _args]
  (bench {})
  (shutdown-agents)
  (System/exit 0))
