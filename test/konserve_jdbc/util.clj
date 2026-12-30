(ns konserve-jdbc.util
  (:require [clojure.java.io :as io]
            [konserve.core :as k]
            [konserve.compliance-test :as ct]
            [konserve-jdbc.core :as core]
            [next.jdbc :as jdbc]
            [next.jdbc.result-set :as rs]
            [konserve.impl.storage-layout :as sl]
            [konserve.impl.defaults :as defaults]
            [konserve.gc :as gc]
            [clojure.core.async :refer [<!!]]
            [clojure.test :refer [is testing]])
  (:import  [java.io File]))

(defn delete-recursively [filename]
  (let [func (fn [func f]
               (when (.isDirectory ^File f)
                 (doseq [^File f2 (.listFiles ^File f)]
                   (func func f2)))
               (try (io/delete-file f) (catch Exception _ nil)))]
    (func func (io/file filename))))

(defn with-dir [^String dir f]
  (.mkdirs (File. dir))
  (f)
  (delete-recursively dir))

;; Test configuration
;; This works with 100k keys but it make testing really slow 
;; for the sake of our sanity we leave it at 1k
(def ^:const default-num-keys 1000)

;; Helper functions for multi-operation tests
(defn generate-keys
  "Generate a vector of keys for testing"
  ([n]
   (mapv #(keyword (str "key-" %)) (range n)))
  ([]
   (generate-keys default-num-keys)))

(defn test-multi-operations-sync
  "Test multi-assoc, multi-get, and multi-dissoc synchronously.
   Inserts N keys using multi-assoc, retrieves them with multi-get, then deletes with multi-dissoc."
  [store db-name num-keys]
  (let [test-keys (generate-keys num-keys)
        ;; Build map for multi-assoc: {:key-0 {:id :key-0 :value "value-key-0"} ...}
        key-value-map (into {} (map (fn [k] [k {:id k :value (str "value-" (name k))}]) test-keys))]

    ;; Multi-assoc all N keys in one atomic operation
    (let [start (System/currentTimeMillis)]
      (k/multi-assoc store key-value-map {:sync? true})
      (let [elapsed (- (System/currentTimeMillis) start)]
        (println (format "%s: Multi-assoc'd %d keys in %d ms (%.2f keys/sec)"
                         db-name num-keys elapsed (/ (* num-keys 1000.0) elapsed)))))

    ;; Verify some keys exist
    (is (k/exists? store :key-0 {:sync? true}))
    (when (> num-keys 5000)
      (let [mid-key (keyword (str "key-" (quot num-keys 2)))]
        (is (k/exists? store mid-key {:sync? true}))))
    (is (k/exists? store (last test-keys) {:sync? true}))

    ;; Count keys after assoc
    (let [all-keys (k/keys store {:sync? true})]
      (is (= num-keys (count all-keys))))

    ;; Multi-get all keys
    (let [start (System/currentTimeMillis)
          result (k/multi-get store test-keys {:sync? true})
          elapsed (- (System/currentTimeMillis) start)]
      (println (format "%s: Multi-get'd %d keys in %d ms (%.2f keys/sec)"
                       db-name num-keys elapsed (/ (* num-keys 1000.0) elapsed)))
      ;; Verify we got all keys back
      (is (= num-keys (count result)))
      ;; Verify values match what we inserted
      (is (= {:id :key-0 :value "value-key-0"} (get result :key-0)))
      (is (= {:id (last test-keys) :value (str "value-" (name (last test-keys)))} (get result (last test-keys)))))

    ;; Multi-get with some missing keys (sparse map behavior)
    (let [mixed-keys [:key-0 :nonexistent-key-1 :key-1 :nonexistent-key-2]
          result (k/multi-get store mixed-keys {:sync? true})]
      ;; Should only contain existing keys
      (is (= 2 (count result)))
      (is (contains? result :key-0))
      (is (contains? result :key-1))
      (is (not (contains? result :nonexistent-key-1)))
      (is (not (contains? result :nonexistent-key-2))))

    ;; Multi-get with all missing keys
    (let [result (k/multi-get store [:missing-1 :missing-2 :missing-3] {:sync? true})]
      (is (= {} result)))

    ;; Multi-dissoc all keys using multi-dissoc
    (let [start (System/currentTimeMillis)]
      (k/multi-dissoc store test-keys {:sync? true})
      (let [elapsed (- (System/currentTimeMillis) start)]
        (println (format "%s: Multi-dissoc'd %d keys in %d ms (%.2f keys/sec)"
                         db-name num-keys elapsed (/ (* num-keys 1000.0) elapsed)))))

    ;; Verify keys are gone
    (is (not (k/exists? store :key-0 {:sync? true})))
    (when (> num-keys 5000)
      (let [mid-key (keyword (str "key-" (quot num-keys 2)))]
        (is (not (k/exists? store mid-key {:sync? true})))))
    (is (not (k/exists? store (last test-keys) {:sync? true})))

    ;; Verify store is empty
    (let [all-keys (k/keys store {:sync? true})]
      (is (zero? (count all-keys))))))

(defn test-multi-operations-async
  "Test multi-assoc, multi-get, and multi-dissoc asynchronously.
   Inserts N keys using multi-assoc, retrieves them with multi-get, then deletes with multi-dissoc."
  [store db-name num-keys]
  (let [test-keys (generate-keys num-keys)
        ;; Build map for multi-assoc: {:key-0 {:id :key-0 :value "value-key-0"} ...}
        key-value-map (into {} (map (fn [k] [k {:id k :value (str "value-" (name k))}]) test-keys))]

    ;; Multi-assoc all N keys in one atomic operation
    (let [start (System/currentTimeMillis)]
      (<!! (k/multi-assoc store key-value-map {:sync? false}))
      (let [elapsed (- (System/currentTimeMillis) start)]
        (println (format "%s (async): Multi-assoc'd %d keys in %d ms (%.2f keys/sec)"
                         db-name num-keys elapsed (/ (* num-keys 1000.0) elapsed)))))

    ;; Verify some keys exist
    (is (<!! (k/exists? store :key-0 {:sync? false})))
    (when (> num-keys 5000)
      (let [mid-key (keyword (str "key-" (quot num-keys 2)))]
        (is (<!! (k/exists? store mid-key {:sync? false})))))
    (is (<!! (k/exists? store (last test-keys) {:sync? false})))

    ;; Count keys after assoc
    (let [all-keys (<!! (k/keys store {:sync? false}))]
      (is (= num-keys (count all-keys))))

    ;; Multi-get all keys
    (let [start (System/currentTimeMillis)
          result (<!! (k/multi-get store test-keys {:sync? false}))
          elapsed (- (System/currentTimeMillis) start)]
      (println (format "%s (async): Multi-get'd %d keys in %d ms (%.2f keys/sec)"
                       db-name num-keys elapsed (/ (* num-keys 1000.0) elapsed)))
      ;; Verify we got all keys back
      (is (= num-keys (count result)))
      ;; Verify values match what we inserted
      (is (= {:id :key-0 :value "value-key-0"} (get result :key-0)))
      (is (= {:id (last test-keys) :value (str "value-" (name (last test-keys)))} (get result (last test-keys)))))

    ;; Multi-get with some missing keys (sparse map behavior)
    (let [mixed-keys [:key-0 :nonexistent-key-1 :key-1 :nonexistent-key-2]
          result (<!! (k/multi-get store mixed-keys {:sync? false}))]
      ;; Should only contain existing keys
      (is (= 2 (count result)))
      (is (contains? result :key-0))
      (is (contains? result :key-1))
      (is (not (contains? result :nonexistent-key-1)))
      (is (not (contains? result :nonexistent-key-2))))

    ;; Multi-get with all missing keys
    (let [result (<!! (k/multi-get store [:missing-1 :missing-2 :missing-3] {:sync? false}))]
      (is (= {} result)))

    ;; Multi-dissoc all keys using multi-dissoc
    (let [start (System/currentTimeMillis)]
      (<!! (k/multi-dissoc store test-keys {:sync? false}))
      (let [elapsed (- (System/currentTimeMillis) start)]
        (println (format "%s (async): Multi-dissoc'd %d keys in %d ms (%.2f keys/sec)"
                         db-name num-keys elapsed (/ (* num-keys 1000.0) elapsed)))))

    ;; Verify keys are gone
    (is (not (<!! (k/exists? store :key-0 {:sync? false}))))
    (when (> num-keys 5000)
      (let [mid-key (keyword (str "key-" (quot num-keys 2)))]
        (is (not (<!! (k/exists? store mid-key {:sync? false}))))))
    (is (not (<!! (k/exists? store (last test-keys) {:sync? false}))))

    ;; Verify store is empty
    (let [all-keys (<!! (k/keys store {:sync? false}))]
      (is (zero? (count all-keys))))))

;; ---------------------------------------------------------------------------
;; Conditional writes
;; ---------------------------------------------------------------------------

(defn test-conditional-writes
  "The contract, both ways round.

   Worth saying what this does NOT establish: konserve compares the revision it
   read against the caller's before it ever reaches the backend, so a backend
   with no storage-level comparison at all still passes this test
   single-threaded. It is the shape of the API that is checked here — the
   refusal, the domain, `absent` — and `test-concurrent-fenced-counter` is what
   checks that the fence has teeth.

   Each arm gets an EMPTY store, which means dropping the table in between and
   not merely reconnecting: `conditional-write-compliance-test` already covers
   sync AND async, so it writes `:cas-async` itself, and the async variant that
   follows would then find its create-if-absent key already present."
  [fresh! release! expected-domain]
  (let [a (fresh!)]
    (try
      ;; Pinned, because the compliance test BRANCHES on the capability: a store
      ;; that declares none takes the "refuses rather than ignores" arm and passes.
      ;; Without this line the whole contract test stays green with the fence
      ;; removed, which is no test at all. It also pins the domain VALUE — a
      ;; `:global` silently becoming `:machine` is a promise quietly withdrawn.
      (is (k/conditional-write? a) "the store must declare conditional-write support")
      (is (= expected-domain (k/conditional-write-domain a)))
      (is (k/conditional-write? a expected-domain))
      (is (k/conditional-dissoc? a) "the store must declare conditional-delete support")
      (ct/conditional-write-compliance-test a)
      (finally (release! a))))
  (let [b (fresh!)]
    (try (<!! (ct/async-conditional-write-compliance-test b)) (finally (release! b)))))

(defn test-concurrent-fenced-counter
  "Many writers, one key, no lost update.

   Each writer gets its OWN store — its own connection, and so its own lock
   registry — because konserve's `go-locked` serialises threads that share one
   store instance, and a test that shares one would pass with no fence at all.
   What is left after that is exactly the window the database closes: read the
   head, be descheduled, write it back over someone else's commit.

   The counter is asserted, not the conflict count: every increment that was
   told it succeeded must be in the total. A backend that silently overwrites
   loses some and the sum comes up short."
  [connect! release! writers per-writer]
  (let [stores (vec (repeatedly writers connect!))
        k :fenced-counter
        _ (k/assoc (first stores) k 0 {:sync? true})
        committed (atom 0)
        conflicts (atom 0)
        run (fn [store]
              (dotimes [_ per-writer]
                (loop [attempt 0]
                  (let [[v rev] (k/get store k nil {:sync? true :with-revision? true})
                        res (try
                              (k/assoc store k (inc v) {:sync? true :expected-revision rev})
                              ::ok
                              (catch Exception e
                                (if (= :konserve/revision-mismatch (:type (ex-data e)))
                                  (do (swap! conflicts inc) ::retry)
                                  (throw e))))]
                    (if (= ::ok res)
                      (swap! committed inc)
                      (do (Thread/sleep (long (rand-int (min 50 (inc attempt)))))
                          (recur (inc attempt))))))))]
    (try
      (doseq [f (mapv #(future (run %)) stores)] @f)
      (let [final (k/get (first stores) k nil {:sync? true})]
        ;; NOT asserted: that `committed` reached its target. Every loop iteration
        ;; increments it exactly once before exiting, so it is true by
        ;; construction and proves nothing.
        ;;
        ;; Asserted instead: that the run was actually contended. Four writers on
        ;; ONE key produce refusals in the hundreds; a run with none would mean the
        ;; writers had serialised and the counter agreeing would be worth nothing.
        (is (pos? @conflicts)
            "no writer was ever refused, so this run did not exercise the fence")
        (is (= (* writers per-writer) final)
            (str "lost updates: " (- (* writers per-writer) final)
                 " of " (* writers per-writer) " committed increments are missing"))
        (println (format "    %d writers x %d increments -> %d, %d conflicts refused"
                         writers per-writer final @conflicts)))
      (finally
        ;; The pool is keyed by the spec, so these stores share one — closing it
        ;; twice is not an error worth failing the test over.
        (doseq [s stores] (try (release! s) (catch Exception _ nil)))))))

(defn test-conditional-delete-keeps-a-newer-value
  "Another writer replaces the key after konserve read it for a conditional
   delete and before the database deletes: the newer value survives.

   konserve's own check has passed by then, so only the condition in the
   statement can refuse. The other write is made while that statement is built,
   which is after the read."
  [connect! release!]
  (let [store (connect!)
        other (connect!)
        statement core/fenced-delete-statement]
    (try
      (doseq [sync? [true false]
              :let [k [:contested-delete sync?]
                    result (fn [r] (if sync? r (<!! r)))
                    delete! (fn [rev]
                              (try (result (k/dissoc store k {:sync? sync? :expected-revision rev}))
                                   (catch Exception e e)))]]
        (k/assoc store k {:v :read} {:sync? true})
        (let [refusal (with-redefs [core/fenced-delete-statement
                                    (fn [& args]
                                      (k/assoc other k {:v :newer} {:sync? true})
                                      (apply statement args))]
                        (delete! (k/revision store k {:sync? true})))]
          (is (= :konserve/revision-mismatch (:type (ex-data refusal)))))
        (is (= {:v :newer} (k/get store k nil {:sync? true})))
        (is (true? (delete! (k/revision store k {:sync? true}))))
        (is (false? (k/exists? store k {:sync? true})))
        (k/assoc store k {:v :again} {:sync? true :expected-revision k/absent})
        (is (= {:v :again} (k/get store k nil {:sync? true})) "the delete left nothing behind"))
      (finally
        (doseq [s [store other]] (release! s))))))

(defn- bytes-of [& xs] (byte-array (map unchecked-byte xs)))

(defn test-duplicate-insert-is-classified
  "The create-if-absent refusal must arrive as a REVISION MISMATCH.

   Not reachable from the public API on demand: konserve reads the key under its
   lock first, so a create-if-absent onto a key that plainly exists is rejected
   before any INSERT is sent. The INSERT is refused only when a competitor lands
   in the gap between that read and the write — a real race, and a rare one to
   schedule on purpose. So the classifier is checked directly here, because
   getting it wrong surfaces as a raw driver exception instead of the mismatch
   the caller is written to retry.

   sqlite is why this test exists: it reports no SQLSTATE at all, so a
   class-23 check alone passes every other database and drops this one."
  [store]
  (let [backing (:backing store)
        conn (:connection backing)
        tbl (:table backing)
        db-type (:dbtype (:db-spec backing))
        id "duplicate-insert-probe"
        stmt #(jdbc/execute-one! conn (core/fenced-insert-statement
                                       db-type tbl id (bytes-of 1) (bytes-of 2) (bytes-of 3)))]
    (try (jdbc/execute! conn [(str "DELETE FROM " tbl " WHERE id = ?") id]) (catch Exception _ nil))
    (stmt)
    (let [e (try (stmt) ::no-refusal (catch java.sql.SQLException e e))]
      (is (not= ::no-refusal e) "the primary key must refuse the second insert")
      (is (core/integrity-violation? e)
          (str "unclassified refusal on " db-type
               ": sqlstate=" (pr-str (.getSQLState ^java.sql.SQLException e))
               " code=" (.getErrorCode ^java.sql.SQLException e))))
    (jdbc/execute! conn [(str "DELETE FROM " tbl " WHERE id = ?") id])))

(defn test-comparison-is-byte-exact
  "The fenced UPDATE must not match metadata that merely STARTS with what we read.

   SQL Server's varbinary comparison treats trailing zero bytes as
   insignificant, so `0x010203` compares equal to a stored `0x0102030000` —
   measured, an UPDATE guarded that way reported one row changed. Serialized
   metadata ending in a zero byte is ordinary, and the write it would wave
   through is precisely the overwrite the fence exists to stop. The dialect
   statement adds a length test there; this checks that it did."
  [store]
  (let [backing (:backing store)
        conn (:connection backing)
        tbl (:table backing)
        db-type (:dbtype (:db-spec backing))
        id "byte-exact-probe"
        stored (bytes-of 1 2 3 0 0)
        prefix (bytes-of 1 2 3)]
    (try (jdbc/execute! conn [(str "DELETE FROM " tbl " WHERE id = ?") id]) (catch Exception _ nil))
    (jdbc/execute-one! conn (core/fenced-insert-statement db-type tbl id (bytes-of 1) stored (bytes-of 3)))
    (let [truncated (jdbc/execute-one!
                     conn (core/fenced-update-statement db-type tbl id (bytes-of 9) (bytes-of 9) (bytes-of 9) prefix))
          honest (jdbc/execute-one!
                  conn (core/fenced-update-statement db-type tbl id (bytes-of 1) (bytes-of 8) (bytes-of 3) stored))
          _ (jdbc/execute-one! conn (core/fenced-update-statement db-type tbl id (bytes-of 1) stored (bytes-of 3) (bytes-of 8)))
          truncated-delete (jdbc/execute-one! conn (core/fenced-delete-statement db-type tbl id prefix))
          honest-delete (jdbc/execute-one! conn (core/fenced-delete-statement db-type tbl id stored))]
      (is (zero? (:next.jdbc/update-count truncated-delete 0))
          (str db-type " deleted a row by a truncated prefix of its metadata"))
      (is (= 1 (:next.jdbc/update-count honest-delete 0))
          (str db-type " refused a delete against the metadata actually stored"))
      (is (zero? (:next.jdbc/update-count truncated 0))
          (str db-type " matched a truncated prefix of the stored metadata"))
      (is (= 1 (:next.jdbc/update-count honest 0))
          (str db-type " refused a write against the metadata actually stored")))
    (jdbc/execute! conn [(str "DELETE FROM " tbl " WHERE id = ?") id])))

(defn test-concurrent-create-if-absent
  "One key, many creators, exactly one winner.

   The other half of the fence, and the half with no revision to compare: the
   losers are refused either by the read konserve takes under its lock or, when
   they slip past it, by the primary key. Both must arrive as a mismatch."
  [connect! release! writers]
  (let [stores (vec (repeatedly writers connect!))
        k :contested-create
        winners (atom 0)
        losers (atom 0)]
    (try
      (doseq [f (mapv (fn [s]
                        (future
                          (try (k/assoc s k {:by (str s)} {:sync? true :expected-revision k/absent})
                               (swap! winners inc)
                               (catch Exception e
                                 (if (= :konserve/revision-mismatch (:type (ex-data e)))
                                   (swap! losers inc)
                                   (throw e))))))
                      stores)]
        @f)
      (is (= 1 @winners) "exactly one create-if-absent may succeed")
      (is (= (dec writers) @losers) "every other creator must be told it lost")
      (finally
        (doseq [s stores] (try (release! s) (catch Exception _ nil)))))))

(defn test-enumeration-does-not-break-fenced-writes
  "A `k/keys` sweep must not manufacture conflicts.

   `list-keys` opens and closes a row for EVERY key it enumerates, and
   `konserve.core/keys` takes no lock at all — so anything the backing evicts on
   close, an enumeration can evict out from under an in-flight conditional write.
   `konserve.gc/sweep!` runs through exactly this path, which makes a background
   GC enough to trigger it.

   A SOLE writer, therefore: no competing writer exists, so every rejection this
   sees is manufactured. Measured before the eviction was gated: 17 of 300."
  [connect! release! iterations]
  (let [store (connect!)
        k :swept-counter
        sweeping (atom true)
        spurious (atom 0)]
    (try
      (k/assoc store k 0 {:sync? true})
      (dotimes [i 40] (k/assoc store (keyword (str "filler-" i)) i {:sync? true}))
      (let [sweeper (future (while @sweeping (k/keys store {:sync? true})))]
        (try
          (dotimes [_ iterations]
            (let [[v rev] (k/get store k nil {:sync? true :with-revision? true})]
              (try (k/assoc store k (inc v) {:sync? true :expected-revision rev})
                   (catch Exception e
                     (if (= :konserve/revision-mismatch (:type (ex-data e)))
                       (swap! spurious inc)
                       (throw e))))))
          (finally (reset! sweeping false) @sweeper)))
      (is (zero? @spurious)
          (str @spurious " of " iterations " fenced writes were rejected with no competing writer"))
      (is (= iterations (k/get store k nil {:sync? true})))
      (finally (try (release! store) (catch Exception _ nil))))))

(defn test-multi-read-cannot-poison-a-fenced-write
  "A concurrent multi-read must not decide what a fenced write compares against.

   The backing has to remember the metadata its read saw, because konserve calls
   `-sync` on a different row than the one it read from. `multi-get` forwards
   whatever opts it is handed, takes no per-key lock, and never closes its rows —
   so if any read carrying `:expected-revision` were allowed to deposit, a
   multi-read could replace an in-flight conditional write's remembered metadata
   with NEWER metadata, and that write would then compare against the value that
   overtook it and land on top.

   Deterministic, not a race: the conditional write is parked inside its `up-fn`,
   which runs after konserve's revision check and before the row is synced.

   SCOPE, since it changed: konserve 0.9.377 refuses `:expected-revision` on
   `multi-get` itself (konserve#175), so on that version and later this exercises
   the pair — and it passes even with the backing's own gate removed, which is
   measured, not assumed. What still proves the gate is
   `test-only-a-fenced-write-deposits`. This one is kept because two independent
   refusals are the point: the backing must not depend on konserve's."
  [connect! release!]
  (let [a (connect!)
        b (connect!)
        k :poison-target
        entered (promise)
        gate (promise)]
    (try
      (k/assoc a k {:v :original} {:sync? true})
      (let [[_ rev] (k/get a k nil {:sync? true :with-revision? true})
            writer (future
                     (try (k/update-in a [k] (fn [v]
                                               (deliver entered true)
                                               (deref gate 20000 :timeout)
                                               (assoc v :v :stale))
                                       {:sync? true :expected-revision rev})
                          ::wrote
                          (catch Exception e (:type (ex-data e) e))))]
        (deref entered 20000 nil)
        ;; someone else commits while the fenced write is parked
        (k/assoc b k {:v :winner} {:sync? true})
        ;; the poisoning read: same store as the parked write, same key, and it
        ;; carries the option. Backgrounded with a timeout only so a future
        ;; konserve that DID take the lock here would not hang the suite.
        (deref (future (try (k/multi-get a [k] {:sync? true :expected-revision rev})
                            (catch Exception _ nil)))
               5000 nil)
        (deliver gate true)
        (is (= :konserve/revision-mismatch (deref writer 20000 :never-returned))
            "the parked write was derived from metadata that has since been replaced")
        (is (= {:v :winner} (k/get a k nil {:sync? true}))
            "the value that committed in between must survive"))
      (finally
        (doseq [s [a b]] (try (release! s) (catch Exception _ nil)))))))

(defn test-only-a-fenced-write-deposits
  "The backing's own gate, driven directly.

   The metadata a conditional write compares against is remembered by the read
   konserve takes under the lock. Which reads may deposit is the whole safety
   property: a read that is not part of a conditional write must leave nothing
   behind, or some later write consumes it and compares against the wrong bytes.

   Driven at the protocol level rather than through `k/multi-get`, because
   konserve now refuses that option on reads before the backing ever sees it
   (konserve#175) — so the end-to-end route can no longer reach this code, and a
   test that goes through it would pass with the gate deleted. The second
   assertion is what keeps this one honest: the same call with a WRITE operation
   must deposit, proving the path being exercised is the real one."
  [connect! release!]
  (let [store (connect!)
        backing (:backing store)]
    (try
      (k/assoc store :deposit-probe {:v 1} {:sync? true})
      (let [store-key (-> (jdbc/execute! (:connection backing)
                                         [(str "SELECT id FROM " (:table backing))]
                                         {:builder-fn rs/as-unqualified-lower-maps})
                          first
                          :id)
            deposits (fn [env]
                       (reset! (:read-cache backing) {})
                       (let [blob (sl/-create-blob backing store-key env)]
                         (sl/-read-header blob env)
                         @(:read-cache backing)))]
        (is (some? store-key) "the probe row must exist for this to test anything")
        (is (empty? (deposits {:sync? true :expected-revision :x :operation :read-edn}))
            "a READ carrying the option must leave nothing for a later write to consume")
        (is (seq (deposits {:sync? true :expected-revision :x :operation :write-edn}))
            "and the read belonging to a conditional WRITE must deposit, or the fence has nothing to compare"))
      (finally (try (release! store) (catch Exception _ nil))))))

;; Paged GC listing and batch deletion (konserve 0.9.407, replikativ/konserve#196)

(defn- page-all
  "Every page of the backing's key scan, by following the cursor to its end."
  [backing limit sync?]
  (loop [cursor nil pages [] guard 0]
    (is (< guard 1000) "the cursor scan terminates")
    (let [env {:sync? sync? :limit limit}
          page (if sync?
                 (sl/-key-page-blobs backing cursor env)
                 (<!! (sl/-key-page-blobs backing cursor env)))
          pages (conj pages page)]
      (if (and (:cursor page) (< guard 1000))
        (recur (:cursor page) pages (inc guard))
        pages))))

(defn test-key-pages
  "The backing's key pages: bounded by `:limit`, in order, ending with a nil
   cursor, and together exactly the physical keys `-keys` lists."
  [store]
  (let [backing (:backing store)]
    (doseq [sync? [true false]]
      (testing (str "sync? " sync?)
        (testing "an empty store is one terminal page"
          (is (= [{:keys [] :cursor nil}] (page-all backing 3 sync?))))))
    (k/multi-assoc store (into {} (map (fn [i] [i {:n i}])) (range 7)) {:sync? true})
    (let [all-keys (vec (sl/-keys backing {:sync? true}))]
      (is (= 7 (count all-keys)))
      (doseq [sync? [true false]]
        (testing (str "sync? " sync?)
          (testing "several pages, the last one short"
            (let [pages (page-all backing 3 sync?)]
              (is (= [3 3 1] (mapv (comp count :keys) pages)))
              (is (= [true true false] (mapv (comp some? :cursor) pages)))
              (is (= (sort all-keys) (mapcat :keys pages)))))
          (testing "a page that fills the limit exactly is followed by an empty terminal page"
            (let [pages (page-all backing 7 sync?)]
              (is (= [7 0] (mapv (comp count :keys) pages)))
              (is (nil? (:cursor (peek pages))))))
          (testing "one page holds everything when the limit is larger"
            (is (= [{:keys (vec (sort all-keys)) :cursor nil}] (page-all backing 100 sync?))))
          (testing "the default limit is 1000"
            (is (= 7 (count (:keys (let [p (sl/-key-page-blobs backing nil {:sync? sync?})]
                                     (if sync? p (<!! p)))))))))))
    (testing "the store advertises key pages and serves logical metadata per page"
      (is (k/paged-keys? store))
      (let [page (k/key-page store nil {:sync? true :limit 4})]
        (is (= 4 (count (:keys page))))
        (is (every? (set (range 7)) (map :key (:keys page))))
        (let [rest-page (<!! (k/key-page store (:cursor page) {:limit 4}))]
          (is (nil? (:cursor rest-page)))
          (is (= (set (range 7)) (set (map :key (concat (:keys page) (:keys rest-page)))))))))))

(defn test-batch-delete
  "The backing's native batch delete: present and missing keys are both
   deleted, a batch larger than one statement is chunked, and a statement that
   fails reports its keys as failed."
  [store]
  (let [backing (:backing store)]
    (doseq [sync? [true false]]
      (testing (str "sync? " sync?)
        (k/multi-assoc store {:a 1 :b 2 :c 3} {:sync? true})
        (let [present (vec (sl/-keys backing {:sync? true}))
              ;; more keys than one DELETE takes on any database
              missing (mapv #(str "missing-" % ".ksv") (range 10001))
              requested (into present missing)
              run (fn [backing ks]
                    (if sync?
                      (sl/-batch-delete-blobs backing ks {:sync? true})
                      (<!! (sl/-batch-delete-blobs backing ks {:sync? false}))))
              result (run backing requested)]
          (is (= 3 (count present)))
          (is (= {:deleted (set requested) :failed {}} result)
              "present and missing keys are both deleted, and every key is accounted for")
          (is (empty? (sl/-keys backing {:sync? true})))
          (testing "a failing statement reports its keys as failed, not deleted"
            (let [broken (assoc backing :table "konserve_no_such_table")
                  result (run broken ["x.ksv" "y.ksv"])]
              (is (= #{} (:deleted result)))
              (is (= #{"x.ksv" "y.ksv"} (set (keys (:failed result)))))
              (is (every? #(instance? Exception %) (vals (:failed result)))))))))
    (testing "the store advertises batch deletion and deletes logical keys"
      (is (k/batch-delete-capable? store))
      (k/multi-assoc store {:x 1 :y 2} {:sync? true})
      (is (= #{:x :y :never-written} (k/batch-dissoc store [:x :y :never-written] {:sync? true})))
      (is (nil? (k/get store :x nil {:sync? true}))))))

(defn test-gc-sweep-pages
  "konserve.gc/sweep! through key pages: it never lists the whole store, and
   deletes exactly the keys outside the whitelist."
  [store]
  (let [live (set (map #(keyword (str "live-" %)) (range 5)))
        garbage (set (map #(keyword (str "garbage-" %)) (range 12)))
        page-calls (atom 0)
        key-page k/key-page]
    (doseq [sync? [true false]]
      (testing (str "sync? " sync?)
        (reset! page-calls 0)
        (k/multi-assoc store (into {} (map (fn [k] [k {:k k}])) (concat live garbage)) {:sync? true})
        (let [cutoff (java.util.Date. (+ (System/currentTimeMillis) 60000))
              deleted (with-redefs [k/keys (fn [& _] (throw (ex-info "full listing during a paged sweep" {})))
                                    k/multi-dissoc (fn [& _] (throw (ex-info "atomic multi-dissoc during a sweep" {})))
                                    k/key-page (fn [& args] (swap! page-calls inc) (apply key-page args))]
                        (if sync?
                          (gc/sweep! store live cutoff 4 {:sync? true :page-size 3})
                          (<!! (gc/sweep! store live cutoff 4 {:sync? false :page-size 3}))))]
          (is (= garbage deleted) "exactly the unreachable keys are deleted")
          (is (= live (set (map :key (k/keys store {:sync? true})))) "the reachable keys survive")
          ;; 17 keys in pages of 3: six pages, the last one short
          (is (= 6 @page-calls))
          (k/multi-dissoc store (vec live) {:sync? true}))))))

(defn test-batch-delete-reports-survivors
  "A DELETE that succeeds but skips a row must not report that key deleted.
   `protect!` installs a trigger that silently skips deleting the row
   `store-key` (in production a row-level security policy can do the same); it
   is called with the backing's connection, its table and that store key."
  [store protect!]
  (let [{:keys [connection table] :as backing} (:backing store)
        protected-key (defaults/key->store-key :protected)
        doomed-key (defaults/key->store-key :doomed)]
    (k/multi-assoc store {:protected 1 :doomed 2} {:sync? true})
    (protect! connection table protected-key)
    (doseq [sync? [true false]]
      (testing (str "sync? " sync?)
        (let [ks [protected-key doomed-key "never-written.ksv"]
              result (if sync?
                       (sl/-batch-delete-blobs backing ks {:sync? true})
                       (<!! (sl/-batch-delete-blobs backing ks {:sync? false})))]
          (is (= #{doomed-key "never-written.ksv"} (:deleted result)))
          (is (= #{protected-key} (set (keys (:failed result)))))
          (is (= :konserve.jdbc/row-not-deleted (:type (ex-data (get (:failed result) protected-key))))))))
    (is (= 1 (k/get store :protected nil {:sync? true})) "the protected row survived")
    (testing "through the store, the batch fails and names the key it could not delete"
      (let [e (try (k/batch-dissoc store [:protected] {:sync? true}) nil
                   (catch Exception e e))]
        (is (some? e))))))
