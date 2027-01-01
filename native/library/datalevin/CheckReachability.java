package datalevin;

import clojure.lang.ExceptionInfo;
import clojure.lang.ISeq;
import clojure.lang.Keyword;
import clojure.lang.RT;
import com.oracle.svm.core.annotate.Substitute;
import com.oracle.svm.core.annotate.TargetClass;
import java.lang.reflect.Method;
import java.util.Set;
import org.graalvm.nativeimage.hosted.Feature;

/** Keep the Clojure compiler and runtime class generation out of the image. */
public final class CheckReachability implements Feature {
    @Override
    public void afterAnalysis(AfterAnalysisAccess access) {
        check(access, "clojure.lang.Compiler",
              Set.of("eval", "load", "loadFile", "compile"));
        check(access, "clojure.lang.DynamicClassLoader",
              Set.of("defineClass", "addURL"));
    }

    private static void check(AfterAnalysisAccess access, String name,
                              Set<String> forbidden) {
        Class<?> type = access.findClassByName(name);
        if (type == null) {
            throw new IllegalStateException("Cannot check " + name);
        }
        for (Method method : type.getDeclaredMethods()) {
            if (forbidden.contains(method.getName())
                    && access.isReachable(method)) {
                throw new IllegalStateException(
                    "Runtime Clojure evaluation is reachable: " + method);
            }
        }
    }
}

// Kept separate because hosted Feature classes cannot run in the image.
final class EmbeddedSubstitutions {
    // Clojure retains callable Vars in the image heap. Replace their runtime
    // bodies only. AOT compilation and namespace initialization still use
    // the real compiler on the build JVM. Check the downstream methods above
    // so a new path around these refusals breaks the build.
    private static ExceptionInfo disabled() {
        return new ExceptionInfo(
            "Runtime Clojure evaluation is unavailable in embedded mode",
            RT.map(Keyword.intern(null, "error"),
                   Keyword.intern("embedded", "no-eval")));
    }

    @TargetClass(className = "clojure.core$eval")
    static final class Eval {
        @Substitute
        static Object invokeStatic(Object form) {
            throw disabled();
        }
    }

    @TargetClass(className = "clojure.core$load_reader")
    static final class LoadReader {
        @Substitute
        static Object invokeStatic(Object reader) {
            throw disabled();
        }
    }

    @TargetClass(className = "clojure.main$load_script")
    static final class LoadScript {
        @Substitute
        static Object invokeStatic(Object path) {
            throw disabled();
        }
    }

    // Clojure implements load-file with an anonymous class in RT. On a
    // Clojure upgrade, verify its numbering. A missing target must fail
    // the image build so the substitution cannot silently disappear.
    @TargetClass(className = "clojure.lang.RT$3")
    static final class LoadFile {
        @Substitute
        Object invoke(Object path) {
            throw disabled();
        }
    }

    @TargetClass(className = "clojure.core$get_proxy_class")
    static final class ProxyClass {
        @Substitute
        static Object invokeStatic(ISeq bases) {
            throw disabled();
        }
    }

    @TargetClass(className = "clojure.core$gen_interface")
    static final class GenInterface {
        @Substitute
        static Object invokeStatic(Object form, Object env, ISeq opts) {
            throw disabled();
        }
    }

    @TargetClass(className = "clojure.repl.deps$add_loader_url")
    static final class AddLoaderUrl {
        @Substitute
        static Object invokeStatic(Object url) {
            throw disabled();
        }
    }

    @TargetClass(className = "clojure.lang.RT")
    static final class Runtime {
        @Substitute
        static void addURL(Object url) {
            throw disabled();
        }

        @Substitute
        static void loadResourceScript(Class<?> context, String path,
                                       boolean failIfMissing) {
            throw disabled();
        }

        @Substitute
        static void compile(String path) {
            throw disabled();
        }
    }
}
