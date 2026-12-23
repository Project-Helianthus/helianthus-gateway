// A synthetic driver namespace at the fetch boundary: the tree listing that the
// page walks, the call field of one namespace and its attribute reads.

const NODE = "/fixture/node";

const base64 = (value) => Buffer.from(JSON.stringify(value)).toString("base64");

const reply = (payload) => ({ ok: true, status: 200, json: async () => payload });

export function driverNamespace({ methods = {}, attributes = {}, streams = [] } = {}) {
  const calls = [];
  const queries = [];
  const key = (local) => ({ namespace: "fixture", instance: "primary", node: "fixture/node", local });
  const member = (local) => ({ descriptor: { withdrawn: false, key: key(local) } });
  const fetch = async (url, init) => {
    const { query, variables } = JSON.parse(init.body);
    queries.push({ url, query, variables });
    if (query.startsWith("query NativeInstances")) {
      return reply({ data: { tree_list: { entries: [{ node: { descriptor: { ref: NODE } } }] } } });
    }
    if (query.startsWith("query NativeMethods")) {
      const entries = [
        ...Object.keys(methods).map((local) => ({ method: member(local) })),
        ...Object.keys(attributes).map((local) => ({ attribute: member(local) })),
        ...streams.map((local) => ({ stream: member(local) })),
      ];
      return reply({ data: { n0: { entries } } });
    }
    if (query.startsWith("query NativeRead")) {
      const local = variables.key.local;
      return reply({ data: { fixture_read: { value: { status: "OK", encoded: base64(attributes[local]) } } } });
    }
    if (query.startsWith("mutation NativeCall")) {
      const local = variables.key.local;
      const args = JSON.parse(Buffer.from(variables.input, "base64").toString("utf8"));
      calls.push({ local, args });
      return reply({ data: { fixture_call: { native: base64(await methods[local](args)), error: null } } });
    }
    throw new Error(`unexpected query: ${query}`);
  };
  return { fetch, calls, queries };
}

// The sandbox globals that a native call needs.
export const nativeGlobals = {
  TextEncoder,
  TextDecoder,
  atob: (text) => Buffer.from(text, "base64").toString("latin1"),
  btoa: (text) => Buffer.from(text, "latin1").toString("base64"),
};
