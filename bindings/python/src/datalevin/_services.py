"""Embedded index, analyzer and model APIs."""
from ._forms import Keyword
from ._resource import ResourceWrapper


def options(value):
    if isinstance(value, dict):
        return {Keyword(k) if isinstance(k, str) else k: options(v)
                for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [options(v) for v in value]
    return Keyword(value) if isinstance(value, str) and value.startswith(":") else value


def service(kind, opts=None, callback=None):
    from ._rust_backend import _native, _library
    return _native().Service(kind, opts, _library(), callback)


class _Index(ResourceWrapper):
    def __init__(self, kv, opts=None):
        self._kv = kv
        handle = kv._kv("index", Keyword(self.kind), Keyword("open"), options(opts or {}))

        def close(index):
            if not kv.closed():
                kv._kv("index", index, Keyword("close"))

        super().__init__(handle, close, lambda _: kv.closed(), self.kind)

    def _call(self, op, *args):
        return self._kv._kv("index", self._require_open(), Keyword(op), *args)

    def _change(self, op, *args):
        self._call(op, *args)
        return self

    def re_index(self, opts=None):
        return self._change("re-index", options(opts or {}))


class SearchIndexWriter(_Index):
    kind = "writer"

    def write(self, ref, text):
        return self._change("write", ref, text)

    def commit(self):
        result = self._call("commit")
        self._handle = None
        return result


class SearchEngine(_Index):
    kind = "search"

    def add_doc(self, ref, text, check_exist=True):
        return self._change("add", ref, text, check_exist)

    def remove_doc(self, ref):
        return self._change("remove", ref)

    def clear_docs(self):
        return self._change("clear")

    def doc_count(self):
        return self._call("count")

    def doc_indexed(self, ref):
        return self._call("indexed", ref)

    def search(self, query, opts=None):
        return self._call("search", query, options(opts or {}))


class VectorIndex(_Index):
    kind = "vector"

    def add_vec(self, ref, vector):
        return self._change("add", ref, list(vector))

    def remove_vec(self, ref):
        return self._change("remove", ref)

    def vec_indexed(self, ref):
        return self._call("indexed", ref)

    def search_vec(self, vector, opts=None):
        return self._call("search", list(vector), options(opts or {}))

    def info(self):
        return self._call("info")

    def force_checkpoint(self):
        return self._change("checkpoint")

    def checkpoint_state(self):
        return self._call("state")

    def clear(self):
        self._call("clear")
        self._handle = None
        return self


def new_search_engine(kv, opts=None):
    return SearchEngine(kv, opts)


def search_index_writer(kv, opts=None):
    return SearchIndexWriter(kv, opts)


def new_vector_index(kv, opts):
    return VectorIndex(kv, opts)


def re_index(index, opts=None):
    return index.re_index(opts)


def create_analyzer(*, tokenizer=None, token_filters=()):
    return {":embedded/analyzer": {"regexp": tokenizer, "filters": list(token_filters)}}


def create_regexp_tokenizer(pattern):
    return getattr(pattern, "pattern", pattern)


def lower_case_token_filter():
    return [":lower-case"]


def unaccent_token_filter():
    return [":unaccent"]


def prefix_token_filter():
    return [":prefix"]


def en_stop_words_token_filter():
    return [":english"]


def create_stop_words_token_filter(words):
    return [":stop-words", list(words)]


def create_ngram_token_filter(min_size, max_size=None):
    return [":ngram", min_size, min_size if max_size is None else max_size]


def create_min_length_token_filter(size):
    return [":min-length", size]


def create_max_length_token_filter(size):
    return [":max-length", size]


def create_stemming_token_filter(language):
    return [":stemming", language]


class _Model(ResourceWrapper):
    def __init__(self, spec, opts=None):
        spec = spec if isinstance(spec, dict) else {":provider": spec}
        handle = service(self.kind, {**spec, **(opts or {})})
        super().__init__(handle, lambda h: h.close(), lambda _: False, self.kind)

    def _call(self, op, *args):
        return self._require_open().call(op, args)

    def metadata(self):
        return self._call("metadata")

    def token_count(self, text, opts=None):
        return self._call("token-count", text, options(opts))


class LLMProvider(_Model):
    kind = "llm"

    def context_size(self):
        return self._call("context-size")

    def generate_text(self, prompt, max_tokens, opts=None):
        return self._call("generate", prompt, max_tokens, options(opts))

    def summarize_text(self, text, max_tokens, opts=None):
        return self._call("summarize", text, max_tokens, options(opts))


class EmbeddingProvider(_Model):
    kind = "embedding"

    def dimensions(self):
        return self._call("dimensions")

    def embed_text(self, text, opts=None):
        return self._call("embed-text", text, options(opts))

    def embed_texts(self, texts, opts=None):
        return self._call("embed-texts", list(texts), options(opts))

    def token_counts(self, texts, opts=None):
        return self._call("token-counts", list(texts), options(opts))

    def truncate_text(self, text, max_tokens, opts=None):
        return self._call("truncate-text", text, max_tokens, options(opts))

    def truncate_item(self, item, max_tokens, opts=None):
        return self._call("truncate-item", item, max_tokens, options(opts))


def new_llm_provider(spec, opts=None):
    return LLMProvider(spec, opts)


def new_embedding_provider(spec, opts=None):
    return EmbeddingProvider(spec, opts)
