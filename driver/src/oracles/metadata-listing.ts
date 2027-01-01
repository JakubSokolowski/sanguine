import {
  CopyObjectCommand,
  GetObjectCommand,
  HeadObjectCommand,
  PutObjectCommand,
} from "@aws-sdk/client-s3";
import { assertAlways, markReachable, oracleOpts } from "../assertions";
import { DATA_BUCKET } from "../config";
import { pickNode, pickThreeNodes } from "../cluster";
import { md5Base64 } from "../crypto";
import { buildSigV4Headers } from "../sigv4";
import { abortSignal, assertAllowedHttpStatus, errorNameOf, httpStatusOf, rawHttpRequest } from "../http-raw";

let metaSeq = 0;
let listEncSeq = 0;

export async function doObjectMetadataCheck(): Promise<void> {
  metaSeq += 1;
  const srcKey = `objmeta/src-${metaSeq}.txt`;
  const copyKeepKey = `objmeta/keep-${metaSeq}.txt`;
  const copyReplKey = `objmeta/repl-${metaSeq}.txt`;
  const body = `metadata-payload-${metaSeq}`;
  const mtimeVal = `${1767225600 + metaSeq}.25`;
  const md5B64 = md5Base64(body);

  const [n1, n2, n3] = pickThreeNodes();

  try {
    await n1.client.send(
      new PutObjectCommand({
        Bucket: DATA_BUCKET,
        Key: srcKey,
        Body: body,
        ContentType: "text/plain",
        CacheControl: "public, max-age=1800",
        ContentDisposition: 'inline; filename="orig.txt"',
        ContentLanguage: "en-US",
        Metadata: {
          mtime: mtimeVal,
          md5chksum: md5B64,
          stage: "roundtrip",
        },
      }),
      { abortSignal: abortSignal() }
    );
  } catch (err) {
    assertAllowedHttpStatus("PutObject(metadata)", n1, httpStatusOf(err), err);
    return;
  }

  try {
    const hd = await n2.client.send(
      new HeadObjectCommand({ Bucket: DATA_BUCKET, Key: srcKey }),
      { abortSignal: abortSignal() }
    );
    const headOk =
      hd.CacheControl === "public, max-age=1800" &&
      hd.ContentDisposition === 'inline; filename="orig.txt"' &&
      hd.ContentLanguage === "en-US" &&
      hd.Metadata?.mtime === mtimeVal &&
      hd.Metadata?.md5chksum === md5B64 &&
      hd.Metadata?.stage === "roundtrip";
    assertAlways("s3_metadata_head_exact", headOk, undefined, oracleOpts(headOk, () => ({ details: {
      node: n2.nodeId,
      srcKey,
      cacheControl: hd.CacheControl,
      contentDisposition: hd.ContentDisposition,
      contentLanguage: hd.ContentLanguage,
      metadata: hd.Metadata ?? {},
    } })));
    if (headOk) markReachable("s3_metadata_roundtrip_ok");
  } catch (err) {
    assertAllowedHttpStatus("HeadObject(metadata)", n2, httpStatusOf(err), err);
  }

  try {
    const gt = await n3.client.send(
      new GetObjectCommand({ Bucket: DATA_BUCKET, Key: srcKey }),
      { abortSignal: abortSignal() }
    );
    const txt = (await gt.Body?.transformToString()) ?? "";
    const getOk =
      txt === body &&
      gt.CacheControl === "public, max-age=1800" &&
      gt.Metadata?.mtime === mtimeVal &&
      gt.Metadata?.md5chksum === md5B64;
    assertAlways("s3_metadata_get_exact", getOk, undefined, oracleOpts(getOk, () => ({ details: {
      node: n3.nodeId,
      srcKey,
      metadata: gt.Metadata ?? {},
    } })));
  } catch (err) {
    assertAllowedHttpStatus("GetObject(metadata)", n3, httpStatusOf(err), err);
  }

  // CopyObject COPY directive preserves all metadata & HTTP headers.
  try {
    await n2.client.send(
      new CopyObjectCommand({
        Bucket: DATA_BUCKET,
        Key: copyKeepKey,
        CopySource: `${DATA_BUCKET}/${srcKey}`,
      }),
      { abortSignal: abortSignal() }
    );
    const hdKeep = await n3.client.send(
      new HeadObjectCommand({ Bucket: DATA_BUCKET, Key: copyKeepKey }),
      { abortSignal: abortSignal() }
    );
    const keepOk =
      hdKeep.CacheControl === "public, max-age=1800" &&
      hdKeep.Metadata?.mtime === mtimeVal &&
      hdKeep.Metadata?.stage === "roundtrip";
    assertAlways("s3_copy_preserves_metadata", keepOk, undefined, oracleOpts(keepOk, () => ({ details: {
      node: n3.nodeId,
      copyKeepKey,
      cacheControl: hdKeep.CacheControl,
      metadata: hdKeep.Metadata ?? {},
    } })));
    if (keepOk) markReachable("s3_copy_metadata_preserved_ok");
  } catch (err) {
    assertAllowedHttpStatus("CopyObject(metadata-keep)", n2, httpStatusOf(err), err);
  }

  // CopyObject REPLACE directive replaces HTTP headers & user metadata cleanly.
  try {
    await n3.client.send(
      new CopyObjectCommand({
        Bucket: DATA_BUCKET,
        Key: copyReplKey,
        CopySource: `${DATA_BUCKET}/${srcKey}`,
        MetadataDirective: "REPLACE",
        ContentType: "application/json",
        CacheControl: "no-cache",
        Metadata: { replaced: "yes" },
      }),
      { abortSignal: abortSignal() }
    );
    const hdRepl = await n1.client.send(
      new HeadObjectCommand({ Bucket: DATA_BUCKET, Key: copyReplKey }),
      { abortSignal: abortSignal() }
    );
    const replOk =
      hdRepl.ContentType === "application/json" &&
      hdRepl.CacheControl === "no-cache" &&
      hdRepl.Metadata?.replaced === "yes" &&
      hdRepl.Metadata?.stage === undefined;
    assertAlways("s3_copy_replaces_metadata", replOk, undefined, oracleOpts(replOk, () => ({ details: {
      node: n1.nodeId,
      copyReplKey,
      contentType: hdRepl.ContentType,
      cacheControl: hdRepl.CacheControl,
      metadata: hdRepl.Metadata ?? {},
    } })));
    if (replOk) markReachable("s3_copy_metadata_replaced_ok");
  } catch (err) {
    assertAllowedHttpStatus("CopyObject(metadata-replace)", n3, httpStatusOf(err), err);
  }

  // >2 KiB user metadata MUST be rejected with 400 MetadataTooLarge.
  try {
    await n1.client.send(
      new PutObjectCommand({
        Bucket: DATA_BUCKET,
        Key: `objmeta/toobig-${metaSeq}.txt`,
        Body: "x",
        Metadata: { huge: "Z".repeat(2050) },
      }),
      { abortSignal: abortSignal() }
    );
    assertAlways("s3_metadata_too_large_rejected", false, undefined, oracleOpts(false, () => ({
      expected: "HTTP 400 MetadataTooLarge",
      actual: "HTTP 200",
      details: { node: n1.nodeId },
    })));
  } catch (err) {
    const st = httpStatusOf(err);
    assertAllowedHttpStatus("PutObject(metadata-toobig)", n1, st, err);
    if (st === 400) {
      const code = errorNameOf(err);
      const ok = code === "MetadataTooLarge";
      assertAlways("s3_metadata_too_large_rejected", ok, undefined, oracleOpts(ok, () => ({
        expected: "HTTP 400 MetadataTooLarge",
        actual: `HTTP 400 ${code}`,
        details: { node: n1.nodeId, error: code },
      })));
      if (ok) markReachable("s3_metadata_too_large_400_ok");
    }
  }
}

export async function doListingEncodingAndOverridesCheck(): Promise<void> {
  listEncSeq += 1;
  const specialKey = `listenc/item ${listEncSeq}+plus.txt`;
  const body = `override-body-${listEncSeq}`;
  const n1 = pickNode();
  const n2 = pickNode(n1.index);

  try {
    await n1.client.send(
      new PutObjectCommand({
        Bucket: DATA_BUCKET,
        Key: specialKey,
        Body: body,
        ContentType: "text/plain",
      }),
      { abortSignal: abortSignal() }
    );
  } catch (err) {
    assertAllowedHttpStatus("PutObject(list-encoding)", n1, httpStatusOf(err), err);
    return;
  }

  const listQuery = "encoding-type=url&fetch-owner=true&list-type=2&prefix=listenc%2F";
  const listPath = `/${DATA_BUCKET}`;
  const listHdrs = buildSigV4Headers({
    method: "GET",
    path: listPath,
    query: listQuery,
    hostHeader: n2.hostHeader,
    date: new Date(),
  });
  const listRes = await rawHttpRequest({
    host: n2.host,
    port: n2.port,
    method: "GET",
    target: `${listPath}?${listQuery}`,
    headers: listHdrs,
  });
  if (listRes !== null && listRes.status === 200) {
    const xml = listRes.body.toString("utf8");
    const encodedKey = `listenc/item%20${listEncSeq}%2Bplus.txt`;
    const encOk = xml.includes("<EncodingType>url</EncodingType>") && xml.includes(`<Key>${encodedKey}</Key>`);
    const ownerOk = xml.includes("<Owner><ID>sanguine</ID><DisplayName>sanguine</DisplayName></Owner>");
    assertAlways("s3_encoding_type_url_xml_valid", encOk, undefined, oracleOpts(encOk, () => ({ details: {
      node: n2.nodeId,
      encodedKey,
      preview: xml.slice(0, 400),
    } })));
    assertAlways("s3_fetch_owner_valid", ownerOk, undefined, oracleOpts(ownerOk, () => ({ details: {
      node: n2.nodeId,
      preview: xml.slice(0, 400),
    } })));
    if (encOk) markReachable("s3_encoding_type_url_ok");
    if (ownerOk) markReachable("s3_fetch_owner_ok");
  }

  try {
    const ov = await n2.client.send(
      new GetObjectCommand({
        Bucket: DATA_BUCKET,
        Key: specialKey,
        ResponseContentType: "application/pdf",
        ResponseContentDisposition: 'attachment; filename="custom.pdf"',
        ResponseCacheControl: "no-store",
      }),
      { abortSignal: abortSignal() }
    );
    const txt = (await ov.Body?.transformToString()) ?? "";
    const ok =
      txt === body &&
      ov.ContentType === "application/pdf" &&
      ov.ContentDisposition === 'attachment; filename="custom.pdf"' &&
      ov.CacheControl === "no-store";
    assertAlways("s3_response_overrides_exact", ok, undefined, oracleOpts(ok, () => ({ details: {
      node: n2.nodeId,
      specialKey,
      contentType: ov.ContentType,
      contentDisposition: ov.ContentDisposition,
      cacheControl: ov.CacheControl,
    } })));
    if (ok) markReachable("s3_response_overrides_ok");
  } catch (err) {
    assertAllowedHttpStatus("GetObject(response-overrides)", n2, httpStatusOf(err), err);
  }
}
