import { isDeepStrictEqual } from "node:util";
import { randomUUID } from "node:crypto";
import { UdfDescriptor } from "./udf-value.js";
import { DatalevinError } from "./errors.js";

// A placeholder lasts only from structural encoding until the owning
// registry can await its serializer. It is never sent to the database.
export class HostValue {
  constructor(value) { this.value = value; }
}

class Binding {
  constructor(name, cls, definition, equals, functions) {
    this.id = randomUUID();
    this.name = name;
    this.cls = cls;
    this.equals = equals;
    this.functions = functions;
    const payload = definition.payload ?? definition[":payload"];
    this.serialize = UdfDescriptor.from(payload.serialize ?? payload[":serialize"]);
    this.deserialize = UdfDescriptor.from(payload.deserialize ?? payload[":deserialize"]);
  }

  async invoke(desc, value) {
    const fn = this.functions.get(desc);
    if (!fn) throw new DatalevinError("Missing UDF binding");
    return fn(value);
  }

  async dump(value) {
    const bytes = await this.invoke(this.serialize, value);
    if (!(bytes instanceof Uint8Array)) {
      throw new TypeError("Custom serializer must return a byte array");
    }
    return Buffer.from(bytes);
  }

  async load(payload) {
    const obj = await this.invoke(this.deserialize, Buffer.from(payload));
    if (Object.getPrototypeOf(obj) !== this.cls.prototype) {
      throw new TypeError(`Deserializer must return ${this.cls.name}`);
    }
    return obj;
  }

  async equal(a, b) {
    const same = await (this.equals ?? isDeepStrictEqual)(a, b);
    if (typeof same !== "boolean") throw new TypeError("Native equality must return a boolean");
    return same;
  }

  async wrap(value) {
    const bytes = await this.dump(value);
    const read = () => this.load(bytes);
    return {
      read,
      codecIdSync: () => this.id,
      hashCodeSync: () => 0,
      equals: async other => this.equal(await read(), await other.read())
    };
  }
}

export class Codecs {
  types = new Map();
  names = new Map();
  functions = new Map();

  bind(name, cls, definition, equals) {
    if (typeof cls !== "function" || !cls.prototype ||
        [Array, Object, Date, Map, Set, Buffer, Uint8Array].includes(cls)) {
      throw new TypeError("Expected a custom JavaScript class");
    }
    name = ":" + name.replace(/^:/, "");
    const next = new Binding(name, cls, definition, equals, this.functions);
    const old = this.types.get(cls.prototype);
    if (old) {
      if (old.name !== name || old.equals !== equals ||
          old.serialize !== next.serialize || old.deserialize !== next.deserialize) {
        throw new Error("Class has a different native type binding");
      }
      return;
    }
    if (this.names.has(name)) throw new Error("Name bound to a different JavaScript class");
    this.types.set(cls.prototype, next);
    this.names.set(name, next);
  }

  async convert(value, outgoing) {
    if (value == null || typeof value !== "object" || Buffer.isBuffer(value)) return value;
    if (value instanceof HostValue) {
      const binding = this.types.get(Object.getPrototypeOf(value.value));
      if (!binding) throw new TypeError("Unsupported Datalevin value");
      return { tag: "native", data: [binding.name, await binding.dump(value.value)] };
    }
    if (Array.isArray(value)) {
      return Promise.all(value.map(item => this.convert(item, outgoing)));
    }
    if (!outgoing && value.tag === "native") {
      const [name, payload] = value.data;
      const binding = this.names.get(name);
      if (!binding) throw new Error(`Missing native type binding for ${name}`);
      return binding.load(payload);
    }
    if (["map", "list", "set"].includes(value.tag)) {
      return { tag: value.tag, data: await this.convert(value.data, outgoing) };
    }
    return value;
  }

  async invoke(input, encode, decode, view) {
    const [desc, args] = input;
    if (desc === ":equal") {
      const [left, right] = args;
      if (left.data[0] !== right.data[0]) return false;
      const binding = this.names.get(left.data[0]);
      return binding.equal(...await this.convert(args, false));
    }
    const descriptor = UdfDescriptor.from(decode(desc));
    const fn = this.functions.get(descriptor);
    if (!fn) throw new DatalevinError("Missing UDF binding");
    if (descriptor.kind === ":serializer" && args[0]?.tag === "native") {
      const [name, bytes] = args[0].data;
      if (this.names.get(name)?.serialize === descriptor) return bytes;
    }
    const values = decode(await this.convert(args, false));
    if (view) values.unshift(view);
    const result = await fn(...values);
    if (descriptor.kind === ":deserializer") {
      const binding = result && this.types.get(Object.getPrototypeOf(result));
      if (binding && binding.deserialize === descriptor) {
        return { tag: "native", data: [binding.name, args[0]] };
      }
      for (const b of this.names.values()) {
        if (b.deserialize === descriptor) throw new TypeError(`Deserializer must return ${b.cls.name}`);
      }
    }
    return this.convert(encode(result), true);
  }
}

const handles = new WeakMap();

export function unwrapHandle(handle) {
  return handles.get(handle) ?? handle;
}

export function boundHandle(handle, registry, codec = registry._nativeBindings) {
  const proxy = new Proxy(handle, {
    get(target, name) {
      const method = target[name];
      if (typeof method !== "function" || name === "constructor") return method;
      return async (...args) => {
        const reply = await method.apply(target, await codec.convert(args, true));
        if (reply.length !== 1) return reply;
        if (["begin", "datalogKv"].includes(name)) {
          return [boundHandle(reply[0], registry, codec)];
        }
        if (name === "simulate") {
          return [[boundHandle(reply[0][0], registry, codec),
                   await codec.convert(reply[0][1], false)]];
        }
        return codec.convert(reply, false);
      };
    }
  });
  handles.set(proxy, handle);
  return proxy;
}
