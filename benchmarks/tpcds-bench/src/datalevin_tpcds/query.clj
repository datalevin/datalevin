(ns datalevin-tpcds.query
  "Translate the fixed DSB single-block MIN query family."
  (:require
   [clojure.java.io :as io]
   [clojure.set :as set]
   [clojure.string :as str]
   [datalevin-tpcds.data :as data])
  (:import
   [net.sf.jsqlparser.expression BinaryExpression DoubleValue Function
    LongValue
    Parenthesis SignedExpression StringValue]
   [net.sf.jsqlparser.expression.operators.relational Between
    ExpressionList InExpression]
   [net.sf.jsqlparser.parser CCJSqlParserUtil]
   [net.sf.jsqlparser.schema Column Table]
   [net.sf.jsqlparser.statement.select Join PlainSelect SelectItem]))

(def query-ids [13 18 19 25 27 40 50 72 84 85 91 99 100 101 102])

(defn- unsupported [value]
  (throw (ex-info "Unsupported DSB SPJ expression or query shape"
                  {:form (str value) :class (class value)})))

(defn epoch-sql
  "Use epoch-day integers and day offsets for the date expressions in this
  suite."
  ^String [sql]
  (-> sql
      (str/replace #"(?i)cast\s*\(\s*'(\d{4}-\d{2}-\d{2})'\s+as\s+date\s*\)"
                   (fn [[_ date]] (str (data/epoch-day date))))
      (str/replace #"(?i)interval\s+'(\d+) day'" "$1")))

(defn substring
  "SQL substring with a one-based start and a bounded length."
  [^String s start length]
  (let [n (.length s)
        i (min n (dec (long start)))]
    (.substring s i (min n (+ i (long length))))))

(defn divide [x y]
  (/ (double x) (double y)))

(defn- table-alias [^Table table]
  (if-let [alias (.getAlias table)] (.getName alias) (.getName table)))

(defn- resolve-column [columns ^Column expr]
  (let [column  (.getColumnName expr)
        table   (.getTable expr)
        alias   (when table (.getName table))
        matches (filter
                  (fn [[a c]] (and (= column c)
                                   (or (nil? alias) (= alias a))))
                  (keys columns))]
    (if (= 1 (count matches))
      (into [:column] (first matches))
      (throw (ex-info "Unknown or ambiguous DSB column"
                      {:column (str expr)})))))

(defn- column? [expr]
  (and (vector? expr)
       (= :column (first expr))))

(defn- column-refs [form]
  (into #{} (filter column?) (tree-seq coll? seq form)))

(def ^:private operators
  {"=" '= "<>" 'not= "!=" 'not= ">" '> ">=" '>= "<" '< "<=" '<=
   "AND" 'and "OR" 'or "LIKE" 'like
   "+" '+ "-" '- "*" '* "/" 'datalevin-tpcds.query/divide})

(def ^:private arithmetic {'+ + '- - '* *})

(defn- numeric-literal [columns column value]
  (if (and (column? column)
           (number? value)
           (= :double (:type (get columns (subvec column 1)))))
    (double value)
    value))

(defn- expression [columns expr]
  (let [lower (partial expression columns)]
    (cond
      (instance? Column expr) (resolve-column columns expr)
      (instance? Parenthesis expr) (lower (.getExpression ^Parenthesis expr))
      (instance? LongValue expr) (.getValue ^LongValue expr)
      (instance? DoubleValue expr) (.getValue ^DoubleValue expr)
      (instance? StringValue expr) (.getValue ^StringValue expr)
      (instance? SignedExpression expr)
      (let [^SignedExpression expr expr
            value                  (lower (.getExpression expr))]
        (when-not (number? value) (unsupported expr))
        (if (= \- (.getSign expr)) (- value) value))

      (instance? Between expr)
      (let [^Between expr expr
            value         (lower (.getLeftExpression expr))]
        (when (.isNot expr) (unsupported expr))
        (list 'and
              (list '>= value (numeric-literal columns value
                                               (lower
                                                 (.getBetweenExpressionStart
                                                   expr))))
              (list '<= value (numeric-literal columns value
                                               (lower (.getBetweenExpressionEnd
                                                        expr))))))

      (instance? InExpression expr)
      (let [^InExpression expr expr
            rhs                (.getRightExpression expr)
            value              (lower (.getLeftExpression expr))]
        (when (or (.isNot expr) (not (instance? ExpressionList rhs)))
          (unsupported expr))
        (let [members (mapv #(numeric-literal columns value (lower %)) rhs)]
          (when (some coll? members) (unsupported expr))
          (list 'in value members)))

      (instance? BinaryExpression expr)
      (let [^BinaryExpression expr
            expr
            op    (get operators (str/upper-case (.getStringExpression expr)))
            left  (lower (.getLeftExpression expr))
            right (lower (.getRightExpression expr))]
        (when-not op (unsupported expr))
        (if (and (arithmetic op)
                 (number? left)
                 (number? right))
          ((arithmetic op) left right)
          (list op (numeric-literal columns right left)
                (numeric-literal columns left right))))

      (instance? Function expr)
      (let [^Function expr expr
            args           (mapv lower (.getParameters expr))]
        (when-not (and (= "substring" (str/lower-case (.getName expr)))
                       (= 3 (count args))
                       (pos-int? (second args))
                       (pos-int? (last args)))
          (unsupported expr))
        (apply list 'datalevin-tpcds.query/substring args))

      :else (unsupported expr))))

(defn- terms [op form]
  (if (and (seq? form)
           (= op (first form)))
    (mapcat #(terms op %) (rest form))
    [form]))

(defn- conjunction [form]
  (if (= 'or (first form))
    (let [branches      (mapv #(vec (terms 'and %)) (terms 'or form))
          refs          (map column-refs branches)
          shared        (filter (apply set/intersection (map set branches))
                                (first branches))
          rest-branches (mapv #(remove (set shared) %) branches)]
      ;; All OR arms must reject NULL in the same columns before we bind those
      ;; columns with mandatory datom patterns.
      (when-not (apply = refs) (unsupported form))
      (cond-> (vec shared)
        (every? seq rest-branches)
        (conj (apply list 'or (map #(apply list 'and %) rest-branches)))))
    [form]))

(defn- from-query [tables ^PlainSelect sql]
  (let [joins     (.getJoins sql)
        aliases   (into (sorted-map)
                        (map (fn [^Table table]
                               (when-not (instance? Table table)
                                 (unsupported table))
                               [(table-alias table) (.getName table)]))
                        (cons (.getFromItem sql) (map #(.getRightItem ^Join %)
                                                      joins)))
        columns   (into {}
                        (for [[alias table] aliases
                              column (or (tables table) (unsupported table))]
                          [[alias (:name column)] column]))
        lower     (partial expression columns)
        projections
        (mapv (fn [^SelectItem item]
                (let [expr (.getExpression item)]
                  (when-not (and (instance? Function expr)
                                 (= "min"
                                    (str/lower-case (.getName ^Function expr)))
                                 (= 1 (count (.getParameters ^Function expr))))
                    (unsupported expr))
                  (let [col (lower (first (.getParameters ^Function expr)))]
                    (if (column? col) col (unsupported expr)))))
              (.getSelectItems sql))
        on-terms  (fn [^Join join]
                    (mapcat #(terms 'and (lower %)) (.getOnExpressions join)))
        inner     (remove #(.isLeft ^Join %) joins)
        mandatory (vec (mapcat conjunction
                               (concat (terms 'and (lower (.getWhere sql)))
                                       (mapcat on-terms inner))))
        required  (set (map second (column-refs mandatory)))
        projected (set (map second projections))
        outer     (filter #(.isLeft ^Join %) joins)
        outer-aliases
        (set (map #(table-alias (.getRightItem ^Join %)) outer))
        predicates
        (into mandatory
              (mapcat (fn [^Join join]
                        (let [alias (table-alias (.getRightItem join))
                              on    (on-terms join)
                              referenced
                              (disj (set (map second (column-refs on))) alias)]
                          (when
                            (seq (set/intersection outer-aliases referenced))
                            (unsupported join))
                          (cond
                            ;; A mandatory predicate on the right rejects the
                            ;; null-extended rows of this LEFT JOIN (DSB Q40).
                            (required alias) on
                            (projected alias) (unsupported join)
                            ;; MIN ignores multiplicity, so unreferenced right
                            ;; sides cannot affect the result (DSB Q72).
                            :else []))))
              outer)]
    {:columns columns :projections projections :predicates predicates}))

(defn- join-equality? [form]
  (and (= '= (first form))
       (= 3 (count form))
       (every? column? (rest form))))

(defn- absent-minimum [{:keys [type]}]
  (case type
    (:long :date) Long/MAX_VALUE
    :double Double/POSITIVE_INFINITY
    :string "\uffff"))

(defn- entity-var [col]
  (symbol (str "?row_" (second col))))

(defn- reference-groups [variables describe]
  ;; A join on a dimension PK and any of its FKs shares the dimension entity
  ;; variable. An FK-to-FK join can share its indexed value directly.
  (into {}
        (keep (fn [[v cols]]
                (let [specs     (map describe cols)
                      primaries (filter #(:primary? (describe %)) cols)
                      bases     (set (map :base specs))]
                  (when (and (some :reference specs)
                             (= 1 (count bases))
                             (every? #(or (:primary? %) (:reference %)) specs)
                             (<= (count primaries) 1))
                    [v {:var (if-let [p (first primaries)] (entity-var p) v)
                        :base (first bases)}]))))
        (group-by variables (keys variables))))

(defn- lower-predicate [form value-var key-base]
  (letfn [(lower [x]
            (cond
              (column? x) (if-let [base (key-base x)]
                            (list 'datalevin-tpcds.data/sql-key (value-var x)
                                  base)
                            (value-var x))
              (seq? x)
              (let [[op a b] x
                    base     (when (column? a) (key-base a))]
                (cond
                  (and base
                       (#{'= 'not= '< '<= '> '>=} op)
                       (number? b))
                  (list op (value-var a) (+ base b))
                  (and base
                       (= op 'in)
                       (vector? b)
                       (every? number? b))
                  (list op (value-var a) (mapv #(+ base %) b))
                  :else (apply list (map lower x))))
              :else x))]
    (lower form)))

(defn- datalog [{:keys [columns projections predicates]}]
  (let [descriptor      #(get columns (subvec % 1))
        attr            (comp :attr descriptor)
        eqs             (filter join-equality? predicates)
        required        (column-refs predicates)
        variables       (reduce (fn [vars [_ left right]]
                                  (let [l (vars left)
                                        r (vars right)]
                                    (update-vals vars #(if (= r %) l %))))
                                (zipmap (sort required)
                                        (map #(symbol (str "?v" %)) (range)))
                                eqs)
        groups          (reference-groups variables descriptor)
        group-for       #(groups (variables %))
        value-var       #(or (:var (group-for %)) (variables %))
        key-base        #(get (group-for %) :base)
        other-required? (fn [col]
                          (some #(and (not= % col) (= (second %) (second col)))
                                required))
        required-patterns
        (fn [col]
          (let [spec (descriptor col)
                e    (entity-var col)
                a    (attr col)
                v    (value-var col)]
            (cond
              (and (:primary? spec)
                   (group-for col))
              (if (other-required? col) [] [[e a]])
              ;; Equality across incompatible key domains uses the SQL scalar.
              (and (:reference spec)
                   (nil? (group-for col)))
              (let [ref-var (symbol (str "?fk_" (second col) "_" (last col)))]
                [[e a ref-var] [(list 'datalevin-tpcds.data/sql-key ref-var
                                      (:base spec)) v]])
              :else [[e a v]])))
        projection-vars (mapv (fn [i col]
                                (or (value-var col) (symbol (str "?min" i))))
                              (range) projections)
        nullable        (mapv (fn [col]
                                (when (and (not (required col))
                                           (:nullable? (descriptor col)))
                                  (absent-minimum (descriptor col))))
                              projections)
        bound-aliases   (set (map second required))
        projection-aliases
        (set (map second projections))]
    (when-not (set/subset? projection-aliases bound-aliases)
      (unsupported {:unbound-projections (set/difference projection-aliases
                                                         bound-aliases)}))
    {:datalog
     (into (into [:find] (map #(list 'min %) projection-vars))
           (concat
            [:where]
            (mapcat required-patterns (sort required))
            (map (fn [pred] [(lower-predicate pred value-var key-base)])
                 (remove join-equality? predicates))
            (keep (fn [[col v sentinel]]
                    (when-not (required col)
                      (if (some? sentinel)
                        [(list 'get-else '$ (entity-var col) (attr col)
                               sentinel) v]
                        [(entity-var col) (attr col) v])))
                  (map vector projections projection-vars nullable))))
     :projection-bases (mapv #(if (required %) (key-base %)
                                  (when (:reference (descriptor %))
                                    (:base (descriptor %))))
                             projections)
     :nullable nullable
     :filter-attrs (into #{} (map attr) required)
     :attrs (into #{} (map attr) (into required projections))}))

(defn compile-query [tables sql]
  (let [sql       (str/trim sql)
        sqlite    (epoch-sql sql)
        statement (CCJSqlParserUtil/parse sqlite)]
    (when-not (and (instance? PlainSelect statement)
                   (nil? (.getGroupBy ^PlainSelect statement))
                   (nil? (.getHaving ^PlainSelect statement)))
      (unsupported statement))
    (assoc (datalog (from-query tables statement)) :postgres sql :sqlite
           sqlite)))

(defn workload-queries [{:keys [dir manifest tables]}]
  (mapv (fn [[id stream]]
          (let [label (format "%03d-%d" id stream)]
            (try
              (assoc (compile-query tables (slurp (io/file dir "queries"
                                                           (str label ".sql"))))
                     :id id :stream stream :label label)
              (catch Exception ex
                (throw (ex-info "Cannot compile DSB query" {:query label}
                                ex))))))
        (for [stream (range (:streams manifest)) id query-ids] [id stream])))

(defn minimum-row
  ([nullable rows] (minimum-row nullable (repeat nil) rows))
  ([nullable bases rows]
   (mapv (fn [sentinel base value]
           (when (and (some? value)
                      (not= sentinel value))
             (if base (data/sql-key value base) value)))
         nullable bases (or (first rows) (repeat (count nullable) nil)))))
