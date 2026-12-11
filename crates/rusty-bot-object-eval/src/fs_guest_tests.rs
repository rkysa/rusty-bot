use super::guest::load_guest;
use super::*;

const NEED_GUEST: &str = "set OBJECT_EVAL_GUEST to the locally built QuickJS Wasm guest";
fn extended_guest() -> JsEvaluator {
    JsEvaluator::new(
        &load_guest(),
        EvalPolicy {
            fuel: 200_000_000,
            ..EvalPolicy::default()
        },
    )
    .expect(NEED_GUEST)
}

#[tokio::test]
#[ignore = "requires the locally built guest; set OBJECT_EVAL_GUEST"]
async fn guest_exposes_only_the_agreed_file_methods_by_default() {
    let guest = JsEvaluator::new(&load_guest(), EvalPolicy::default()).unwrap();
    let output = guest
        .eval(
            r#"
            const names = Reflect.ownKeys(objectFs).sort();
            return {names, allMethods:names.every(name => typeof objectFs[name] === 'function'),
                args:arguments.length, frozen:Object.isFrozen(objectFs), legacy:typeof objects,
                publish:typeof publish, functions:typeof functions};
            "#,
            &Value::Null,
            Objects::new(memory()),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(
        output.value,
        json!({
            "names":["access","appendFile","copyFile","mkdir","open","opendir","readFile",
                "readdir","rename","rm","rmdir","stat","unlink","writeFile"],
            "allMethods":true,"args":2,"frozen":true,"legacy":"undefined","publish":"undefined",
            "functions":"undefined"
        })
    );
}

#[tokio::test]
#[ignore = "requires the locally built guest; set OBJECT_EVAL_GUEST"]
async fn object_fs_browses_and_manages_folders() {
    let store = memory();
    let cancel = CancellationToken::new();
    store
        .put("input/a.txt", b"cedar".to_vec(), cancel.clone())
        .await
        .unwrap();
    store
        .put("input/sub/b.txt", b"pine".to_vec(), cancel.clone())
        .await
        .unwrap();
    store
        .put("input/empty/", vec![], cancel.clone())
        .await
        .unwrap();
    store
        .put("scratch/shadow.txt", b"opaque".to_vec(), cancel.clone())
        .await
        .unwrap();
    let guest = extended_guest();
    let result = guest.eval(r#"
        const fs = objectFs;
        const code = async fn => { try { await fn(); } catch (e) { return e.code; } };
        const root = await fs.readdir('/');
        const entries = (await fs.readdir('/input', {withFileTypes:true})).map(e =>
            [e.name,e.parentPath,e.isFile(),e.isDirectory(),e.isSymbolicLink()]);
        const dir = await fs.opendir('/input');
        const streamed = [];
        for await (const entry of dir) streamed.push(entry.name);
        const closed = await code(() => dir.read());
        const first = await fs.mkdir('/scratch/a/b', {recursive:true});
        const again = (await fs.mkdir('/scratch/a/b', {recursive:true})) === undefined;
        await fs.copyFile('/input/a.txt', '/scratch/a/b/a.txt');
        const file = await fs.stat('/scratch/a/b/a.txt');
        const folder = await fs.stat('/scratch/a/b');
        const full = await code(() => fs.rmdir('/scratch/a/b'));
        await fs.rename('/scratch/a', '/scratch/moved');
        await fs.rename('/scratch/moved/b/a.txt', '/scratch/moved/b/renamed');
        const text = await fs.readFile('/scratch/moved/b/renamed', {encoding:'utf8'});
        await fs.unlink('/scratch/moved/b/renamed');
        await fs.rmdir('/scratch/moved/b');
        await fs.mkdir('/scratch/moved/nested');
        await fs.rm('/scratch/moved', {recursive:true});
        const gone = await code(() => fs.access('/scratch/moved'));
        return {root,entries,streamed:streamed.sort(),closed,first,again,types:[file.size,file.isFile(),folder.isDirectory()],
            full,text,gone,empty:await fs.readdir('/input/empty'),scratch:await fs.readdir('/scratch')};
    "#, &Value::Null, Objects::new(store), cancel).await.unwrap();
    assert_eq!(
        result.value,
        json!({
            "root":["input","scratch"],
            "entries":[["a.txt","/input",true,false,false],["empty","/input",false,true,false],["sub","/input",false,true,false]],
            "streamed":["a.txt","empty","sub"],"closed":"ERR_DIR_CLOSED","first":"/scratch/a","again":true,
            "types":[5,true,true],"full":"ENOTEMPTY","text":"cedar","gone":"ENOENT","empty":[],"scratch":[]
        })
    );
}

#[tokio::test]
#[ignore = "requires the locally built guest; set OBJECT_EVAL_GUEST"]
async fn object_fs_matches_accepted_io_shapes_and_keeps_writes_staged() {
    let store = memory();
    let cancel = CancellationToken::new();
    store
        .put(
            "bad.txt",
            vec![0xef, 0xbb, 0xbf, 0x61, 0xe2, 0x82, 0x62],
            cancel.clone(),
        )
        .await
        .unwrap();
    let guest = extended_guest();
    let result = guest.eval(r#"
        const fs = objectFs;
        const p = 'scratch/result';
        const plain = (await fs.writeFile(p, 'a🌲')) === undefined;
        const appended = (await fs.appendFile(p, '\ud800\0b', 'utf-8')) === undefined;
        const text = await fs.readFile(p, 'utf8');
        const old = await fs.open(p);
        const w = await fs.open(p, 'w');
        const buf = new Uint8Array([9,128,0,42,9]);
        const wr = await w.write(buf, 1, 3, null);
        const closed = (await w.close()) === undefined && (await w.close()) === undefined;
        const r = await fs.open(p, 'r');
        const target = new Uint8Array(5).fill(9);
        const rd = await r.read(target, 1, 4, null);
        const eof = (await r.read(target, 0, 1)).bytesRead;
        const fromOld = new Uint8Array(16);
        const oldRead = await old.read(fromOld, 0, 16);
        await r.close(); await old.close();
        return {plain,appended,text,closed,wr:wr.bytesWritten,rd:rd.bytesRead,buffers:wr.buffer === buf && rd.buffer === target,
            target:[...target],eof,old:[...fromOld.slice(0,oldRead.bytesRead)],malformed:await fs.readFile('bad.txt','utf8')};
    "#, &Value::Null, Objects::new(store), cancel).await.unwrap();
    assert_eq!(
        result.value,
        json!({"plain":true,"appended":true,"text":"a🌲�\0b","closed":true,
        "wr":3,"rd":3,"buffers":true,"target":[9,128,0,42,9],"eof":0,
        "old":[97,240,159,140,178,239,191,189,0,98],"malformed":"\u{feff}a�b"})
    );
}

#[tokio::test]
#[ignore = "requires the locally built guest; set OBJECT_EVAL_GUEST"]
async fn object_fs_cannot_mutate_storage_and_rejects_out_of_scope_options() {
    let store = memory();
    let cancel = CancellationToken::new();
    store
        .put("a.txt", b"original".to_vec(), cancel.clone())
        .await
        .unwrap();
    let io = Objects::new(store.clone());
    let guest = extended_guest();
    let result = guest
        .eval(
            r#"
        const fs = objectFs;
        const code = async fn => { try { await fn(); } catch (e) { return e.code; } };
        const refs = await Promise.all([
            () => fs.unlink('/a.txt'), () => fs.rename('/a.txt','/scratch/a.txt'),
            () => fs.rename('/scratch','/scratch/moved'), () => fs.writeFile('/a.txt','changed'),
            () => fs.mkdir('/scratch/../elsewhere'), () => fs.copyFile('/a.txt','/copy'),
            () => fs.readFile('/a.txt',{flag:'r+'}), () => fs.readdir('/',{recursive:true}),
            () => fs.rm('/scratch/never',{force:true,recursive:true}),
        ].map(code));
        await fs.copyFile('a.txt', '/scratch/a');
        const exists = await code(() => fs.copyFile('a.txt', '/scratch/a', 1));
        const w = await fs.open('/scratch/staged','wx');
        await w.write(new Uint8Array([1]),0);
        const busy = await code(() => fs.rm('/scratch/staged'));
        const r = await fs.open('/scratch/a');
        const position = await code(() => r.read(new Uint8Array(2),0,2,0));
        await r.close();
        return {refs,exists,busy,position,publish:typeof publish};
    "#,
            &Value::Null,
            io.clone(),
            cancel.clone(),
        )
        .await
        .unwrap();
    assert_eq!(
        result.value,
        json!({"refs":["EROFS","EROFS","EBUSY","EROFS","EINVAL","EROFS","ENOTSUP","ENOTSUP",null],
        "exists":"EEXIST","busy":"EBUSY","position":"ENOTSUP","publish":"undefined"})
    );
    assert_eq!(
        store.get("a.txt", 16, cancel.clone()).await.unwrap(),
        b"original"
    );
    let result = guest
        .eval(
            "return await objectFs.readdir('/scratch');",
            &Value::Null,
            io,
            cancel,
        )
        .await
        .unwrap();
    assert_eq!(result.value, json!([]));
}

#[tokio::test]
#[ignore = "requires the locally built guest; set OBJECT_EVAL_GUEST"]
async fn object_fs_streams_large_text_with_utf8_split_across_chunks() {
    let store = memory();
    let result = extended_guest()
        .eval(
            r#"
            const text = 'x'.repeat(8191) + '🌲\n';
            await objectFs.writeFile('/scratch/long.txt', text);
            const read = await objectFs.readFile('/scratch/long.txt', 'utf8');
            const file = await objectFs.open('/scratch/long.txt');
            const buffer = new Uint8Array(9000);
            const first = await file.read(buffer, 0, 8192);
            const split = buffer[first.bytesRead - 1];
            const second = await file.read(buffer, 4, 5, null);
            await file.close();
            return {exact:read === text, sizes:[first.bytesRead,second.bytesRead], split, tail:[...buffer.slice(4,8)]};
            "#,
            &Value::Null,
            Objects::new(store),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(
        result.value,
        json!({"exact":true,"sizes":[8192,4],"split":240,"tail":[159,140,178,10]})
    );
}

#[tokio::test]
#[ignore = "requires the locally built guest; set OBJECT_EVAL_GUEST"]
async fn object_fs_publication_is_explicit_and_pins_the_selected_version() {
    let store = memory();
    let io = Objects::new(store.clone());
    let cancel = CancellationToken::new();
    let guest = JsEvaluator::new(
        &load_guest(),
        EvalPolicy {
            allow_publish: true,
            ..EvalPolicy::default()
        },
    )
    .expect(NEED_GUEST);
    let script = r#"
        await objectFs.writeFile('/scratch/a', 'first');
        publish('/scratch/a', 'output');
        await objectFs.writeFile('/scratch/a', 'second');
        await objectFs.unlink('/scratch/a');
        if (input.fail) throw Error('abort');
        return 'ok';
    "#;
    assert!(matches!(
        guest
            .eval(script, &json!({"fail":true}), io.clone(), cancel.clone())
            .await,
        Err(EvalError::Script)
    ));
    assert_eq!(
        store.metadata("output", cancel.clone()).await,
        Err(ObjectError::NotFound)
    );
    let result = guest
        .eval(script, &json!({"fail":false}), io, cancel.clone())
        .await
        .unwrap();
    assert_eq!(result.published.unwrap().key, "output");
    assert_eq!(store.get("output", 16, cancel).await.unwrap(), b"first");
}
