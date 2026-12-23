import {
  CopyObjectCommand,
  GetObjectCommand,
  HeadObjectCommand,
  ListObjectsV2Command,
  PutObjectCommand,
} from "@aws-sdk/client-s3";
import { createHash } from "node:crypto";
import * as savescum from "@savescum/sdk";
import { DATA_BUCKET } from "../config";
import { pickNode, pickThreeNodes } from "../cluster";
import { buildSigV4Headers } from "../sigv4";
import { abortSignal, assertAllowedHttpStatus, httpStatusOf, rawHttpRequest } from "../http-raw";

let metaSeq = 0;
let listEncSeq = 0;

export async function doObjectMetadataCheck(): Promise<void> {
  metaSeq += 1;
  const srcKey = `m7meta/src-${metaSeq}.txt`;
  const copyKeepKey = `m7meta/keep-${metaSeq}.txt`;
  const copyReplKey = `m7meta/repl-${metaSeq}.txt`;
  const body = `m7-metadata-payload-${metaSeq}`;
  const mtimeVal = `${1767225600 + metaSeq}.25`;
  const md5B64 = createHash("md5").update(body, "utf8").digest("base64");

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
          stage: "m7",
        },
      }),
      { abortSignal: abortSignal() }
    );
  } catch (err) {
    assertAllowedHttpStatus("PutObject(m7-meta)", n1, httpStatusOf(err), err);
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
      hd.Metadata?.stage === "m7";
    savescum.always("s3_m7_metadata_head_exact", headOk, {
      node: n2.nodeId,
      srcKey,
      cacheControl: hd.CacheControl,
      contentDisposition: hd.ContentDisposition,
      contentLanguage: hd.ContentLanguage,
      metadata: hd.Metadata ?? {},
    });
    if (headOk) savescum.reachable("s3_m7_metadata_roundtrip_ok");
  } catch (err) {
    assertAllowedHttpStatus("HeadObject(m7-meta)", n2, httpStatusOf(err), err);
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
    savescum.always("s3_m7_metadata_get_exact", getOk, {
      node: n3.nodeId,
      srcKey,
      metadata: gt.Metadata ?? {},
    });
  } catch (err) {
    assertAllowedHttpStatus("GetObject(m7-meta)", n3, httpStatusOf(err), err);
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
      hdKeep.Metadata?.stage === "m7";
    savescum.always("s3_m7_copy_preserves_metadata", keepOk, {
      node: n3.nodeId,
      copyKeepKey,
      cacheControl: hdKeep.CacheControl,
      metadata: hdKeep.Metadata ?? {},
    });
    if (keepOk) savescum.reachable("s3_m7_copy_metadata_preserved_ok");
  } catch (err) {
    assertAllowedHttpStatus("CopyObject(m7-keep)", n2, httpStatusOf(err), err);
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
    savescum.always("s3_m7_copy_replaces_metadata", replOk, {
      node: n1.nodeId,
      copyReplKey,
      contentType: hdRepl.ContentType,
      cacheControl: hdRepl.CacheControl,
      metadata: hdRepl.Metadata ?? {},
    });
    if (replOk) savescum.reachable("s3_m7_copy_metadata_replaced_ok");
  } catch (err) {
    assertAllowedHttpStatus("CopyObject(m7-replace)", n3, httpStatusOf(err), err);
  }

  // >2 KiB user metadata MUST be rejected with 400 MetadataTooLarge.
  try {
    await n1.client.send(
      new PutObjectCommand({
        Bucket: DATA_BUCKET,
        Key: `m7meta/toobig-${metaSeq}.txt`,
        Body: "x",
        Metadata: { huge: "Z".repeat(2050) },
      }),
      { abortSignal: abortSignal() }
    );
    savescum.always("s3_m7_metadata_too_large_rejected", false, { node: n1.nodeId });
  } catch (err) {
    const st = httpStatusOf(err);
    assertAllowedHttpStatus("PutObject(m7-toobig)", n1, st, err);
    if (st === 400) savescum.reachable("s3_m7_metadata_too_large_400_ok");
  }
}

export async function doListingEncodingAndOverridesCheck(): Promise<void> {
  listEncSeq += 1;
  const specialKey = `m7list/item ${listEncSeq}+plus.txt`;
  const body = `m7-override-body-${listEncSeq}`;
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
    assertAllowedHttpStatus("PutObject(m7-list)", n1, httpStatusOf(err), err);
    return;
  }

  const listQuery = "encoding-type=url&fetch-owner=true&list-type=2&prefix=m7list%2F";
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
    const encodedKey = `m7list/item%20${listEncSeq}%2Bplus.txt`;
    const encOk = xml.includes("<EncodingType>url</EncodingType>") && xml.includes(`<Key>${encodedKey}</Key>`);
    const ownerOk = xml.includes("<Owner><ID>sanguine</ID><DisplayName>sanguine</DisplayName></Owner>");
    savescum.always("s3_m7_encoding_type_url_xml_valid", encOk, {
      node: n2.nodeId,
      encodedKey,
      preview: xml.slice(0, 400),
    });
    savescum.always("s3_m7_fetch_owner_valid", ownerOk, {
      node: n2.nodeId,
      preview: xml.slice(0, 400),
    });
    if (encOk) savescum.reachable("s3_m7_encoding_type_url_ok");
    if (ownerOk) savescum.reachable("s3_m7_fetch_owner_ok");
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
    savescum.always("s3_m7_response_overrides_exact", ok, {
      node: n2.nodeId,
      specialKey,
      contentType: ov.ContentType,
      contentDisposition: ov.ContentDisposition,
      cacheControl: ov.CacheControl,
    });
    if (ok) savescum.reachable("s3_m7_response_overrides_ok");
  } catch (err) {
    assertAllowedHttpStatus("GetObject(m7-overrides)", n2, httpStatusOf(err), err);
  }
}
