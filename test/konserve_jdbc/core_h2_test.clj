(ns konserve-jdbc.core-h2-test
  (:require [clojure.test :refer [deftest is testing use-fixtures]]
            [clojure.string :as str]
            [clojure.core.async :refer [<!!]]
            [konserve.compliance-test :refer [compliance-test]]
            [konserve-jdbc.core :as jc :refer [release]]
            [konserve.core :as k]
            [konserve.secret :as secret]
            [konserve.store :as store]
            [konserve.impl.storage-layout :as sl]
            [konserve-jdbc.util :refer [with-dir test-multi-operations-sync
                                        test-multi-operations-async
                                        test-conditional-writes
                                        test-concurrent-fenced-counter
                                        test-concurrent-create-if-absent
                                        test-duplicate-insert-is-classified
                                        test-comparison-is-byte-exact
                                        test-conditional-delete-keeps-a-newer-value
                                        test-enumeration-does-not-break-fenced-writes
                                        test-multi-read-cannot-poison-a-fenced-write
                                        test-only-a-fenced-write-deposits
                                        test-key-pages
                                        test-batch-delete
                                        test-gc-sweep-pages
                                        default-num-keys]])
  (:import [java.util UUID]
           [java.util.logging Handler Logger SimpleFormatter]
           [com.mchange.v2.log MLog]
           [com.mchange.v2.log.jdk14logging Jdk14MLog]
           [com.mchange.v2.c3p0 C3P0Registry]))

(use-fixtures :once (partial with-dir "./tmp/h2"))

(def db-spec
  {:backend :jdbc
   :dbtype "h2"
   :dbname "./tmp/h2/konserve;DB_CLOSE_ON_EXIT=FALSE"
   :user "sa"
   :password ""
   :id (UUID/randomUUID)})

(deftest jdbc-compliance-sync-test
  (let [spec (assoc db-spec :table "compliance_test")
        _ (store/delete-store spec {:sync? true})
        store (store/connect-store spec {:sync? true})]
    (testing "Compliance test with synchronous store"
      (compliance-test store))
    (release store {:sync? true})
    (store/delete-store spec {:sync? true})))

(deftest jdbc-compliance-async-test
  (let [spec (assoc db-spec :table "compliance_test")
        _ (<!! (store/delete-store spec {:sync? false}))
        store (<!! (store/connect-store spec {:sync? false}))]
    (testing "Compliance test with asynchronous store"
      (compliance-test store))
    (<!! (release store {:sync? false}))
    (<!! (store/delete-store spec {:sync? false}))))

(deftest table-is-the-physical-store-boundary-test
  (let [table "physical_identity_test"
        a (assoc db-spec :table table
                 :id #uuid "11111111-1111-1111-1111-111111111111")
        b (assoc db-spec :table table
                 :id #uuid "22222222-2222-2222-2222-222222222222")]
    (store/delete-store a {:sync? true})
    (is (false? (store/store-exists? a {:sync? true})))
    (let [store-a (store/create-store a {:sync? true})]
      (try
        (k/assoc store-a :owner :a {:sync? true})
        (is (true? (store/store-exists? b {:sync? true}))
            "existence follows the table; changing only :id does not name new bytes")
        (let [store-b (store/connect-store b {:sync? true})]
          (try
            (is (= :a (k/get store-b :owner nil {:sync? true}))
                "different IDs do not partition one table")
            (finally
              (release store-b {:sync? true}))))
        (finally
          (release store-a {:sync? true})
          (store/delete-store a {:sync? true}))))))

(deftest backing-answers-store-exists-test
  (testing "the backing implements `-store-exists?`, which konserve >= 0.9.385
            probes on every connect — without it every connect threw
            AbstractMethodError"
    (let [spec (assoc db-spec :table "backing_exists_test")]
      (store/delete-store spec {:sync? true})
      (let [st (store/create-store spec {:sync? true})]
        (try
          (k/assoc st :k 1 {:sync? true})
          (is (true? (sl/-store-exists? (:backing st) {:sync? true})))
          (is (true? (<!! (sl/-store-exists? (:backing st) {:sync? false}))))
          (testing "and connecting to the existing store finds its data"
            (let [again (store/connect-store spec {:sync? true})]
              (try
                (is (= 1 (k/get again :k nil {:sync? true})))
                (finally (release again {:sync? true})))))
          (store/delete-store spec {:sync? true})
          (is (false? (sl/-store-exists? (:backing st) {:sync? true}))
              "a dropped table is a missing store")
          (finally
            (release st {:sync? true})
            (store/delete-store spec {:sync? true})))))))

(deftest jdbc-multi-operations-sync-test
  (let [spec (assoc db-spec :table "multi_test")
        _ (store/delete-store spec {:sync? true})
        store (store/connect-store spec {:sync? true})]
    (testing "Multi-operations test with synchronous store"
      (test-multi-operations-sync store "H2" default-num-keys))
    (release store {:sync? true})
    (store/delete-store spec {:sync? true})))

(deftest jdbc-multi-operations-async-test
  (let [spec (assoc db-spec :table "multi_test")
        _ (<!! (store/delete-store spec {:sync? false}))
        store (<!! (store/connect-store spec {:sync? false}))]
    (testing "Multi-operations test with asynchronous store"
      (test-multi-operations-async store "H2" default-num-keys))
    (<!! (release store {:sync? false}))
    (<!! (store/delete-store spec {:sync? false}))))

(deftest jdbc-conditional-write-test
  (let [spec (assoc db-spec :table "conditional_test")
        _ (store/delete-store spec {:sync? true})]
    (testing "Conditional write contract on H2"
      (test-conditional-writes #(do (store/delete-store spec {:sync? true})
                                    (store/connect-store spec {:sync? true}))
                               #(release % {:sync? true})
                               :machine))
    (store/delete-store spec {:sync? true})))

(deftest jdbc-concurrent-fenced-counter-test
  (let [spec (assoc db-spec :table "fenced_counter_test")
        _ (store/delete-store spec {:sync? true})]
    (testing "Concurrent fenced increments on H2 lose nothing"
      (test-concurrent-fenced-counter #(store/connect-store spec {:sync? true})
                                      #(release % {:sync? true})
                                      4 15))
    (store/delete-store spec {:sync? true})))

(deftest jdbc-fence-mechanism-test
  (let [spec (assoc db-spec :table "fence_mechanism_test")
        _ (store/delete-store spec {:sync? true})
        store (store/connect-store spec {:sync? true})]
    (testing "The database refuses a duplicate key in a way we can classify (H2)"
      (test-duplicate-insert-is-classified store))
    (testing "The fenced comparison is byte-exact (H2)"
      (test-comparison-is-byte-exact store))
    (release store {:sync? true})
    (store/delete-store spec {:sync? true})))

(deftest jdbc-concurrent-create-if-absent-test
  (let [spec (assoc db-spec :table "contested_create_test")
        _ (store/delete-store spec {:sync? true})]
    (testing "Contested create-if-absent on H2 has exactly one winner"
      (test-concurrent-create-if-absent #(store/connect-store spec {:sync? true})
                                        #(release % {:sync? true})
                                        4))
    (store/delete-store spec {:sync? true})))

(deftest jdbc-conditional-delete-race-test
  (let [spec (assoc db-spec :table "contested_delete_test")
        _ (store/delete-store spec {:sync? true})]
    (testing "A conditional delete keeps a value written since it was read on H2"
      (test-conditional-delete-keeps-a-newer-value #(store/connect-store spec {:sync? true})
                                                   #(release % {:sync? true})))
    (store/delete-store spec {:sync? true})))

(deftest jdbc-enumeration-vs-fenced-write-test
  (let [spec (assoc db-spec :table "swept_counter_test")
        _ (store/delete-store spec {:sync? true})]
    (testing "A k/keys sweep does not manufacture conflicts on H2"
      (test-enumeration-does-not-break-fenced-writes #(store/connect-store spec {:sync? true})
                                                     #(release % {:sync? true})
                                                     150))
    (store/delete-store spec {:sync? true})))

(deftest jdbc-multi-read-poisoning-test
  (let [spec (assoc db-spec :table "poison_test")
        _ (store/delete-store spec {:sync? true})]
    (testing "A multi-read cannot redirect a fenced write on H2"
      (test-multi-read-cannot-poison-a-fenced-write #(store/connect-store spec {:sync? true})
                                                    #(release % {:sync? true})))
    (store/delete-store spec {:sync? true})))

(deftest jdbc-deposit-gate-test
  (let [spec (assoc db-spec :table "deposit_gate_test")
        _ (store/delete-store spec {:sync? true})]
    (testing "Only a conditional write's own read deposits metadata on H2"
      (test-only-a-fenced-write-deposits #(store/connect-store spec {:sync? true})
                                         #(release % {:sync? true})))
    (store/delete-store spec {:sync? true})))

;; ---------------------------------------------------------------------------
;; Connection pool lifecycle
;;
;; The pool is shared by every store on a database, so releasing one store must
;; not close it for the others. This is the downstream failure that motivated
;; the refcount: datahike's `create-database`/`delete-database` release their
;; store when done, which used to close the pool every other tenant was using.
;; ---------------------------------------------------------------------------

(def tenant-spec
  (assoc db-spec :dbname "./tmp/h2/tenants;DB_CLOSE_ON_EXIT=FALSE"))

(defn- tenant-pools
  "The registry entries belonging to `tenant-spec`'s database."
  []
  (into {}
        (filter (fn [[_ {:keys [db-spec]}]]
                  (= (:dbname db-spec) (:dbname tenant-spec))))
        (jc/pool-status)))

(defn- tenant-refs []
  (some-> (first (vals (tenant-pools))) :refs))

(defn- roundtrips? [store k]
  (k/assoc store k {:written k} {:sync? true})
  (= {:written k} (k/get store k nil {:sync? true})))

(deftest wrapped-credentials-test
  (let [password "h2-wrapped-password"
        wrong-password "h2-wrong-password"
        inline-password "h2-url-password"
        value (atom password)
        password-ref (secret/ref #(deref value))
        opts {:sync? true}
        spec {:backend :jdbc
              :id (random-uuid)
              :jdbcUrl (secret/secret "jdbc:h2:./tmp/h2/wrapped;DB_CLOSE_ON_EXIT=FALSE")
              :user (secret/secret "sa")
              :password password-ref
              :acquireRetryAttempts 1
              :breakAfterAcquireFailure true}
        messages (atom [])
        formatter (SimpleFormatter.)
        logger (Logger/getLogger "com.mchange")
        handler (proxy [Handler] []
                  (publish [record] (swap! messages conj (.format formatter record)))
                  (flush [])
                  (close []))
        prior (MLog/forceMLog (Jdk14MLog.))]
    (.addHandler logger handler)
    (try
      (let [st (store/create-store spec opts)]
        (try
          (is (store/-secret-aware? :jdbc))
          (is (identical? password-ref (get-in st [:backing :db-spec :password])))
          (is (roundtrips? st :with-secret))
          (is (true? (store/store-exists? spec opts)))
          (doseq [x [st (:backing st) (jc/pool-status) @jc/pool]]
            (is (not (str/includes? (pr-str x) password))))
          (testing "a wrong password for the same URL cannot reuse an authenticated pool"
            (doseq [bad-spec [(assoc spec :password (secret/secret wrong-password))
                              (assoc spec :jdbcUrl
                                     (secret/secret (str "jdbc:h2:./tmp/h2/wrapped;invalid-" inline-password)))]]
              (let [e (try
                        (store/connect-store bad-spec opts)
                        nil
                        (catch clojure.lang.ExceptionInfo e e))]
                (is (= :konserve-jdbc.core/connect-failed (:type (ex-data e))))
                (is (not-any? #(str/includes? (pr-str [(ex-data e) e]) %)
                              [password wrong-password inline-password])))))
          (finally
            (store/delete-store spec opts)
            (reset! value nil)
            (is (= :closed (store/release-store spec st opts))))))
      (is (some #(str/includes? % "Initializing c3p0 pool") @messages))
      (is (not-any? #(str/includes? (pr-str @messages) %)
                    [password wrong-password inline-password]))
      (finally
        (.removeHandler logger handler)
        (MLog/forceMLog prior)))))

(deftest username-is-the-user-test
  (testing "`:username` still names the user, as next.jdbc's pool accepted it"
    (let [spec {:backend :jdbc :id (random-uuid)
                :jdbcUrl "jdbc:h2:./tmp/h2/username;DB_CLOSE_ON_EXIT=FALSE"
                :username "sa" :password ""}
          st (store/create-store spec {:sync? true})]
      (try
        (is (roundtrips? st :with-username))
        (is (secret/credential? (get-in st [:backing :db-spec :user])))
        (finally
          (store/delete-store spec {:sync? true})
          (store/release-store spec st {:sync? true}))))))

(deftest pool-is-refcounted-test
  (testing "two stores on one database share one pool, released independently"
    (let [a (jc/connect-store (assoc tenant-spec :table "tenant_a") :opts {:sync? true})
          b (jc/connect-store (assoc tenant-spec :table "tenant_b") :opts {:sync? true})]
      (is (= 1 (count (tenant-pools))) "one pool per database, not per table")
      (is (= 2 (tenant-refs)))
      (is (= :retained (jc/release a {:sync? true})) "a co-tenant still holds the pool")
      (is (= 1 (tenant-refs)))
      (is (roundtrips? b :b) "releasing one store leaves the other working")
      (is (= :already-released (jc/release a {:sync? true}))
          "a second release must not hand back a reference twice")
      (is (= 1 (tenant-refs)))
      (is (roundtrips? b :b-again))
      (is (= :closed (jc/release b {:sync? true})) "the last holder closes the pool")
      (is (empty? (tenant-pools)))
      (jc/delete-store (assoc tenant-spec :table "tenant_a") :opts {:sync? true})
      (jc/delete-store (assoc tenant-spec :table "tenant_b") :opts {:sync? true}))))

(deftest delete-store-leaves-co-tenants-alive-test
  (testing "deleting one tenant's store does not close the shared pool (downstream reproducer)"
    (let [a (jc/connect-store (assoc tenant-spec :table "doomed") :opts {:sync? true})
          b (jc/connect-store (assoc tenant-spec :table "survivor") :opts {:sync? true})]
      (is (roundtrips? b :before))
      (jc/release a {:sync? true})
      (jc/delete-store (assoc tenant-spec :table "doomed") :opts {:sync? true})
      (is (roundtrips? b :after) "the surviving store still works after a sibling is deleted")
      (is (= :closed (jc/release b {:sync? true})))
      (jc/delete-store (assoc tenant-spec :table "survivor") :opts {:sync? true}))))

(deftest force-release-and-recovery-test
  (testing ":force? closes a pool others still hold, and the next connect rebuilds it"
    (let [a (jc/connect-store (assoc tenant-spec :table "forced_a") :opts {:sync? true})
          _ (jc/connect-store (assoc tenant-spec :table "forced_b") :opts {:sync? true})]
      (is (= 2 (tenant-refs)))
      (is (= :closed (jc/release a {:sync? true :force? true})))
      (is (empty? (tenant-pools)))
      (let [b2 (jc/connect-store (assoc tenant-spec :table "forced_b" :validate-pool? true)
                                 :opts {:sync? true})]
        (is (roundtrips? b2 :recovered) "a fresh pool is built rather than a dead one handed out")
        (is (= :closed (jc/release b2 {:sync? true})))
        (jc/delete-store (assoc tenant-spec :table "forced_a") :opts {:sync? true})
        (jc/delete-store (assoc tenant-spec :table "forced_b") :opts {:sync? true})))))

(deftest failed-connect-releases-reference-test
  (testing "a connect that fails after taking a pool reference hands it back"
    (let [a (jc/connect-store (assoc tenant-spec :table "good") :opts {:sync? true})]
      (is (= 1 (tenant-refs)))
      (dotimes [_ 5]
        (is (thrown? Exception
                     (jc/connect-store (assoc tenant-spec :table "bad name!!") :opts {:sync? true}))))
      (is (= 1 (tenant-refs)) "failed connects must not pin the shared pool open")
      (is (= :closed (jc/release a {:sync? true})))
      (is (empty? (tenant-pools)))
      (jc/delete-store (assoc tenant-spec :table "good") :opts {:sync? true}))))

(deftest sync-and-async-share-one-pool-test
  (testing "the same database connected sync and async is one pool, not two"
    (let [a (jc/connect-store (assoc tenant-spec :table "mode_a") :opts {:sync? true})
          b (<!! (jc/connect-store (assoc tenant-spec :table "mode_b") :opts {:sync? false}))]
      (is (= 1 (count (tenant-pools))))
      (is (= 2 (tenant-refs)))
      (is (= :retained (jc/release a {:sync? true})))
      (is (= :closed (<!! (jc/release b {:sync? false}))))
      (jc/delete-store (assoc tenant-spec :table "mode_a") :opts {:sync? true})
      (jc/delete-store (assoc tenant-spec :table "mode_b") :opts {:sync? true}))))

(deftest caller-spec-addresses-the-pool-test
  (testing "remove-from-pool retires and eventually closes the old generation"
    (let [a (jc/connect-store (assoc tenant-spec :table "addr") :opts {:sync? true})]
      (is (= 1 (tenant-refs)))
      (jc/remove-from-pool tenant-spec)
      (is (empty? (tenant-pools)) "the caller's own spec must address the pool")
      (is (= [1] (mapv :refs (jc/retired-pool-status))))
      (is (roundtrips? a :forgotten-but-alive))
      (is (= :closed (jc/release a {:sync? true})))
      (is (empty? (jc/retired-pool-status))
          "the retired datasource closes when its last holder releases")
      (jc/delete-store (assoc tenant-spec :table "addr") :opts {:sync? true}))))

(deftest retired-generation-is-independent-of-replacement-test
  (testing "old holders release their generation, never its replacement"
    (let [a (jc/connect-store (assoc tenant-spec :table "generation_a") :opts {:sync? true})
          b (jc/connect-store (assoc tenant-spec :table "generation_b") :opts {:sync? true})]
      (jc/remove-from-pool tenant-spec)
      (let [replacement (jc/connect-store (assoc tenant-spec :table "generation_c")
                                          :opts {:sync? true})]
        (is (= 1 (tenant-refs)))
        (is (= [2] (mapv :refs (jc/retired-pool-status))))
        (is (= :retained (jc/release a {:sync? true})))
        (is (= [1] (mapv :refs (jc/retired-pool-status))))
        (is (roundtrips? replacement :replacement-still-live))
        (is (= :closed (jc/release replacement {:sync? true})))
        (is (empty? (tenant-pools)))
        (is (roundtrips? b :retired-still-live))
        (is (= :closed (jc/release b {:sync? true})))
        (is (empty? (jc/retired-pool-status))))
      (doseq [t ["generation_a" "generation_b" "generation_c"]]
        (jc/delete-store (assoc tenant-spec :table t) :opts {:sync? true})))))

(deftest failed-pool-build-closes-datasource-test
  (testing "a failed initial checkout does not leak into c3p0's global registry"
    (let [before (set (C3P0Registry/allPooledDataSources))
          bad-spec {:jdbcUrl "jdbc:no-such-konserve-driver:test"
                    :acquireRetryAttempts 1
                    :breakAfterAcquireFailure true}]
      (is (thrown? java.sql.SQLException (jc/get-connection bad-spec)))
      (is (= before (set (C3P0Registry/allPooledDataSources))))
      (is (empty? (jc/pool-status))))))

(deftest pool-status-redacts-credentials-test
  (testing "diagnostic specs cannot expose credentials embedded in JDBC URLs"
    (let [diagnostic (#'konserve-jdbc.core/diagnostic-spec
                      {:jdbcUrl (str "jdbc:postgresql://alice:secret@example.test/db"
                                     "?user=alice&password=secret&access_token=token-value")
                       :user "alice"
                       :password "secret"})
          rendered (pr-str diagnostic)]
      (is (not (contains? diagnostic :user)))
      (is (not (contains? diagnostic :password)))
      (is (not-any? #(str/includes? rendered %)
                    ["alice" "secret" "token-value"])))))

(deftest repeated-validation-failure-throws-test
  (testing "a failed retry throws instead of returning the datasource just closed"
    (with-redefs-fn {#'konserve-jdbc.core/probe-pool
                     (fn [_] (java.sql.SQLException. "probe failed"))}
      #(is (thrown-with-msg?
            clojure.lang.ExceptionInfo
            #"failed its liveness probe"
            (jc/connect-store (assoc tenant-spec
                                     :table "validation_failure"
                                     :validate-pool? true)
                              :opts {:sync? true}))))
    (is (empty? (tenant-pools)))))

(deftest stale-holder-cannot-close-rebuilt-pool-test
  (testing "after an out-of-band close and rebuild, old holders' releases are no-ops"
    (let [spec (assoc tenant-spec :validate-pool? true)
          a (jc/connect-store (assoc spec :table "stale_a") :opts {:sync? true})
          b (jc/connect-store (assoc spec :table "stale_b") :opts {:sync? true})]
      (is (= 2 (tenant-refs)))
      (is (= :closed (jc/release-pool! tenant-spec :force? true)) "simulated out-of-band close")
      (let [c (jc/connect-store (assoc spec :table "stale_c") :opts {:sync? true})]
        (is (= 1 (tenant-refs)))
        (is (= :stale (jc/release a {:sync? true})) "a's reference was against the dead pool")
        (is (= 1 (tenant-refs)))
        (is (roundtrips? c :survives-stale-release) "the rebuilt pool is still open")
        (is (= :stale (jc/release b {:sync? true})))
        (is (= :closed (jc/release c {:sync? true})))
        (is (empty? (tenant-pools))))
      (doseq [t ["stale_a" "stale_b" "stale_c"]]
        (jc/delete-store (assoc tenant-spec :table t) :opts {:sync? true})))))

(deftest hand-built-backing-releases-test
  (testing "a JDBCTable built by hand, with no lifecycle metadata, still releases"
    (let [backing (jc/->JDBCTable tenant-spec nil "hand_built" (atom {}))]
      (is (nil? (:state (meta backing))))
      (is (= :absent (jc/release {:backing backing} {:sync? true}))))))

(deftest ^:scale pool-scale-test
  (testing "1000 concurrent tenants share one deliberately small pool"
    (let [spec (assoc tenant-spec
                      :dbname "./tmp/h2/scale;DB_CLOSE_ON_EXIT=FALSE"
                      ;; a small pool with a real timeout: if the refcount ever
                      ;; regressed into a pool-per-store, this would exhaust the
                      ;; database rather than hang forever
                      :maxPoolSize 8 :minPoolSize 2 :checkoutTimeout 30000)
          tenants 1000
          stores (mapv deref
                       (doall (for [i (range tenants)]
                                (future (jc/connect-store (assoc spec :table (str "scale_" (mod i 10)))
                                                          :opts {:sync? true})))))
          pools (into {}
                      (filter (fn [[_ {:keys [db-spec]}]] (= (:dbname db-spec) (:dbname spec))))
                      (jc/pool-status))]
      (is (= tenants (count stores)))
      (is (= 1 (count pools)) "one pool for a thousand tenants")
      (is (= tenants (:refs (first (vals pools)))))
      (let [survivor (first stores)
            results (mapv deref (doall (for [s (rest stores)]
                                         (future (jc/release s {:sync? true})))))]
        (is (= {:retained (dec tenants)} (frequencies results))
            "no release but the last one closes anything")
        (is (roundtrips? survivor :survivor) "the last tenant standing still works")
        (is (= :closed (jc/release survivor {:sync? true}))))
      (doseq [t (range 10)]
        (jc/delete-store (assoc spec :table (str "scale_" t)) :opts {:sync? true})))))

(deftest jdbc-key-pages-test
  (let [spec (assoc db-spec :table "key_pages_test")
        _ (store/delete-store spec {:sync? true})
        store (store/connect-store spec {:sync? true})]
    (testing "Paged physical-key scan on H2"
      (test-key-pages store))
    (release store {:sync? true})
    (store/delete-store spec {:sync? true})))

(deftest jdbc-batch-delete-test
  (let [spec (assoc db-spec :table "batch_delete_test")
        _ (store/delete-store spec {:sync? true})
        store (store/connect-store spec {:sync? true})]
    (testing "Non-atomic batch deletion on H2"
      (test-batch-delete store))
    (release store {:sync? true})
    (store/delete-store spec {:sync? true})))

(deftest jdbc-gc-sweep-pages-test
  (let [spec (assoc db-spec :table "gc_sweep_test")
        _ (store/delete-store spec {:sync? true})
        store (store/connect-store spec {:sync? true})]
    (testing "konserve.gc/sweep! pages and batch-deletes on H2"
      (test-gc-sweep-pages store))
    (release store {:sync? true})
    (store/delete-store spec {:sync? true})))

(deftest driver-properties-and-encryption-test
  (let [opts {:sync? true}
        key (secret/secret (apply str (repeat 64 "a")))
        spec {:backend :jdbc :id (random-uuid)
              :jdbcUrl "jdbc:h2:./tmp/h2/properties;DB_CLOSE_ON_EXIT=FALSE"
              :properties {:user "sa" :password (secret/from-fn (constantly "h2-example"))}
              :config {:encoding {:encryptor {:type :aes-gcm :key key}}}}]
    (try
      (let [st (store/create-store spec opts)]
        (try
          (is (= key (get-in st [:config :encryptor :key])))
          (is (not (contains? (:properties (store/store-config st)) :password)))
          (is (not (str/includes? (pr-str st) "h2-example")))
          (k/assoc st :example 42 opts)
          (is (true? (store/store-exists? spec opts)))
          (finally (store/release-store spec st opts))))
      (let [st (store/connect-store spec opts)]
        (try
          (is (= 42 (k/get st :example nil opts)))
          (finally (store/release-store spec st opts))))
      (finally (store/delete-store spec opts)))
    (is (false? (store/store-exists? spec opts)))))
