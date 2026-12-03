package io.confluent.connect.s3.storage;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import io.confluent.connect.s3.util.LogCaptureAppender;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.confluent.connect.s3.S3SinkConnectorConfig;
import software.amazon.awssdk.awscore.exception.AwsServiceException;
import software.amazon.awssdk.services.s3.model.HeadObjectResponse;
import software.amazon.awssdk.services.s3.model.HeadObjectRequest;
import software.amazon.awssdk.awscore.exception.AwsErrorDetails;

import io.confluent.connect.s3.S3SinkConnectorTestBase;
import io.confluent.connect.s3.errors.FileExistsException;
import io.findify.s3mock.S3Mock;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.errors.RetriableException;
import org.junit.Before;
import software.amazon.awssdk.services.s3.model.ServerSideEncryption;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.model.S3Exception;

import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.core.exception.SdkException;
import software.amazon.awssdk.services.s3.S3Client;
import org.junit.Test;
import software.amazon.awssdk.services.s3.model.AbortMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.CreateMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.CreateMultipartUploadResponse;
import software.amazon.awssdk.services.s3.model.CompleteMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.CompleteMultipartUploadResponse;
import software.amazon.awssdk.services.s3.model.UploadPartResponse;
import software.amazon.awssdk.services.s3.model.UploadPartRequest;

import org.mockito.ArgumentCaptor;
import org.mockito.Captor;
import org.mockito.MockitoAnnotations;

import java.io.IOException;
import java.util.Map;

public class S3OutputStreamTest extends S3SinkConnectorTestBase {

  private S3Client s3Mock;
  private S3OutputStream stream;
  final static String S3_TEST_KEY_NAME = "key";
  final static String S3_EXCEPTION_MESSAGE = "this is an s3 exception";
  final static String GZIP = "gzip";

  @Captor
  ArgumentCaptor<CreateMultipartUploadRequest> initMultipartRequestCaptor;

  @Captor
  ArgumentCaptor<CompleteMultipartUploadRequest> completeMultipartRequestCaptor;

  @Before
  public void before() throws Exception {
    super.setUp();
    s3Mock = mock(S3Client.class);
    stream = new S3OutputStream(S3_TEST_KEY_NAME, connectorConfig, s3Mock);
    MockitoAnnotations.initMocks(this);
  }
  
  private CreateMultipartUploadResponse mockCreateMultipartResponse = CreateMultipartUploadResponse.builder()
      .bucket("my-bucket")
      .key("my-object-key")
      .uploadId("upload-id-123")
      .build();
  
  private CompleteMultipartUploadResponse mockCompleteMultipartResponse = CompleteMultipartUploadResponse.builder()
      .bucket("my-bucket")
      .key("my-object-key")
      .build();
  
  private UploadPartResponse mockUploadPartResponse = UploadPartResponse.builder()
      .eTag("etag-123")
      .build();
  
  private HeadObjectResponse mockHeadObjectResponse = HeadObjectResponse.builder()
      .build();

  @Test
  public void testPropagateUnretriableS3Exceptions() {
    SdkClientException e = SdkClientException.builder().message(S3_EXCEPTION_MESSAGE).build();

    when(s3Mock.createMultipartUpload(any(CreateMultipartUploadRequest.class))).thenThrow(e);
    assertThrows(IOException.class, () -> stream.commit());
  }

  @Test
  public void testPropagateRetriableS3Exceptions() {
    AwsServiceException e = AwsServiceException.builder().message(S3_EXCEPTION_MESSAGE).build();

    when(s3Mock.createMultipartUpload(any(CreateMultipartUploadRequest.class))).thenThrow(e);
    assertThrows(IOException.class, () -> stream.commit());
  }

  @Test
  public void testPropagateOtherRetriableS3Exceptions() {
    when(s3Mock.createMultipartUpload(any(CreateMultipartUploadRequest.class))).thenThrow(AwsServiceException.builder().message(S3_EXCEPTION_MESSAGE).build());
    assertThrows(IOException.class, () -> stream.commit());
  }

  @Test
  public void testNewMultipartUploadAESSSE() throws IOException {

    Map<String, String> props = createProps();
    props.put(S3SinkConnectorConfig.SSEA_CONFIG, ServerSideEncryption.AES256.toString());
    stream = new S3OutputStream(S3_TEST_KEY_NAME, new S3SinkConnectorConfig(props), s3Mock);

    when(s3Mock.createMultipartUpload(any(CreateMultipartUploadRequest.class))).thenReturn(mockCreateMultipartResponse);
    stream.newMultipartUpload();

    verify(s3Mock).createMultipartUpload(initMultipartRequestCaptor.capture());

    assertNotNull(initMultipartRequestCaptor.getValue());
    assertEquals(ServerSideEncryption.AES256, initMultipartRequestCaptor.getValue().serverSideEncryption());
    assertNull(initMultipartRequestCaptor.getValue().sseCustomerKey());
    assertNull(initMultipartRequestCaptor.getValue().ssekmsKeyId());
  }

  @Test
  public void testNewMultipartUploadKMSSSE() throws IOException {

    Map<String, String> props = createProps();
    props.put(S3SinkConnectorConfig.SSEA_CONFIG, ServerSideEncryption.AWS_KMS.toString());
    props.put(S3SinkConnectorConfig.SSE_KMS_KEY_ID_CONFIG, "key1");
    stream = new S3OutputStream(S3_TEST_KEY_NAME, new S3SinkConnectorConfig(props), s3Mock);

    when(s3Mock.createMultipartUpload(any(CreateMultipartUploadRequest.class))).thenReturn(mockCreateMultipartResponse);
    stream.newMultipartUpload();

    verify(s3Mock).createMultipartUpload(initMultipartRequestCaptor.capture());

    assertNotNull(initMultipartRequestCaptor.getValue());
    assertEquals(ServerSideEncryption.AWS_KMS, initMultipartRequestCaptor.getValue().serverSideEncryption());
    assertNotNull(initMultipartRequestCaptor.getValue().ssekmsKeyId());
    assertNull(initMultipartRequestCaptor.getValue().sseCustomerKey());

  }

  @Test
  public void testNewMultipartUploadCustomerKeySSE() throws IOException {

    Map<String, String> props = createProps();
    props.put(S3SinkConnectorConfig.SSEA_CONFIG, ServerSideEncryption.AES256.toString());
    props.put(S3SinkConnectorConfig.SSE_CUSTOMER_KEY, "key1");
    stream = new S3OutputStream(S3_TEST_KEY_NAME, new S3SinkConnectorConfig(props), s3Mock);

    when(s3Mock.createMultipartUpload(any(CreateMultipartUploadRequest.class))).thenReturn(mockCreateMultipartResponse);
    stream.newMultipartUpload();

    verify(s3Mock).createMultipartUpload(initMultipartRequestCaptor.capture());

    assertNotNull(initMultipartRequestCaptor.getValue());
    assertEquals("AES256", initMultipartRequestCaptor.getValue().sseCustomerAlgorithm());
    assertNotNull(initMultipartRequestCaptor.getValue().sseCustomerKey());
    assertNull(initMultipartRequestCaptor.getValue().ssekmsKeyId());

  }

  @Test
  public void testNewMultipartUploadDefaultSSE() throws IOException {
    stream = new S3OutputStream(S3_TEST_KEY_NAME, connectorConfig, s3Mock);

    when(s3Mock.createMultipartUpload(any(CreateMultipartUploadRequest.class))).thenReturn(mockCreateMultipartResponse);
    stream.newMultipartUpload();

    verify(s3Mock).createMultipartUpload(initMultipartRequestCaptor.capture());

    assertNotNull(initMultipartRequestCaptor.getValue());
    assertNull(initMultipartRequestCaptor.getValue().serverSideEncryption());
    assertNull(initMultipartRequestCaptor.getValue().sseCustomerKey());
    assertNull(initMultipartRequestCaptor.getValue().ssekmsKeyId());
  }

  @Test
  public void testCompleteMultipartUploadWithConditionalWrites() throws IOException {
    Map<String, String> props = super.createProps();
    props.put(S3SinkConnectorConfig.ENABLE_CONDITIONAL_WRITES_CONFIG, "true");
    props.put(S3SinkConnectorConfig.ROTATE_SCHEDULE_INTERVAL_MS_CONFIG, "100");

    stream = new S3OutputStream(S3_TEST_KEY_NAME, new S3SinkConnectorConfig(props), s3Mock);

    when(s3Mock.completeMultipartUpload(any(CompleteMultipartUploadRequest.class))).thenReturn(mockCompleteMultipartResponse);
    when(s3Mock.createMultipartUpload(any(CreateMultipartUploadRequest.class))).thenReturn(mockCreateMultipartResponse);
    when(s3Mock.uploadPart(any(UploadPartRequest.class), any(RequestBody.class))).thenReturn(mockUploadPartResponse);

    stream.commit();

    verify(s3Mock).completeMultipartUpload(completeMultipartRequestCaptor.capture());

    assertNotNull(completeMultipartRequestCaptor.getValue());
    assertEquals("*", completeMultipartRequestCaptor.getValue().ifNoneMatch());
  }

  @Test
  public void testCompleteMultipartUploadWithoutConditionalWrites() throws IOException {
    Map<String, String> props = super.createProps();
    props.put(S3SinkConnectorConfig.ENABLE_CONDITIONAL_WRITES_CONFIG, "false");
    props.put(S3SinkConnectorConfig.ROTATE_SCHEDULE_INTERVAL_MS_CONFIG, "100");

    stream = new S3OutputStream(S3_TEST_KEY_NAME, new S3SinkConnectorConfig(props), s3Mock);

    when(s3Mock.completeMultipartUpload(any(CompleteMultipartUploadRequest.class))).thenReturn(mockCompleteMultipartResponse);
    when(s3Mock.createMultipartUpload(any(CreateMultipartUploadRequest.class))).thenReturn(mockCreateMultipartResponse);
    when(s3Mock.uploadPart(any(UploadPartRequest.class), any(RequestBody.class))).thenReturn(mockUploadPartResponse);

    stream.commit();

    verify(s3Mock).completeMultipartUpload(completeMultipartRequestCaptor.capture());

    assertNotNull(completeMultipartRequestCaptor.getValue());
    assertNull(completeMultipartRequestCaptor.getValue().ifNoneMatch());
  }

  @Test(expected = FileExistsException.class)
  public void testCompleteMultipartUploadThrowsExceptionWhenFileExists() throws IOException {
    Map<String, String> props = super.createProps();
    props.put(S3SinkConnectorConfig.ENABLE_CONDITIONAL_WRITES_CONFIG, "true");
    props.put(S3SinkConnectorConfig.ROTATE_SCHEDULE_INTERVAL_MS_CONFIG, "100");

    stream = new S3OutputStream(S3_TEST_KEY_NAME, new S3SinkConnectorConfig(props), s3Mock);

    AwsServiceException exception = S3Exception.builder().statusCode(412)
        .build();

    when(s3Mock.completeMultipartUpload(any(CompleteMultipartUploadRequest.class))).thenThrow(exception);
    when(s3Mock.createMultipartUpload(any(CreateMultipartUploadRequest.class))).thenReturn(mockCreateMultipartResponse);
    when(s3Mock.uploadPart(any(UploadPartRequest.class), any(RequestBody.class))).thenReturn(mockUploadPartResponse);
    when(s3Mock.headObject(any(HeadObjectRequest.class))).thenReturn(mockHeadObjectResponse);

    stream.commit();

    verify(s3Mock).completeMultipartUpload(completeMultipartRequestCaptor.capture());

    assertNotNull(completeMultipartRequestCaptor.getValue());
    assertNull(completeMultipartRequestCaptor.getValue().ifNoneMatch());
  }

  @Test(expected = FileExistsException.class)
  public void testCompleteMultipartUploadThrowsExceptionWhenS3Returns200WithPreconditionFailedError() throws IOException {
    Map<String, String> props = super.createProps();
    props.put(S3SinkConnectorConfig.ENABLE_CONDITIONAL_WRITES_CONFIG, "true");
    props.put(S3SinkConnectorConfig.ROTATE_SCHEDULE_INTERVAL_MS_CONFIG, "100");

    stream = new S3OutputStream(S3_TEST_KEY_NAME, new S3SinkConnectorConfig(props), s3Mock);

    AwsServiceException exception = S3Exception.builder().statusCode(200)
        .awsErrorDetails(AwsErrorDetails.builder().errorCode("PreconditionFailed").build())
        .build();

    when(s3Mock.completeMultipartUpload(any(CompleteMultipartUploadRequest.class))).thenThrow(exception);
    when(s3Mock.createMultipartUpload(any(CreateMultipartUploadRequest.class))).thenReturn(mockCreateMultipartResponse);
    when(s3Mock.uploadPart(any(UploadPartRequest.class), any(RequestBody.class))).thenReturn(mockUploadPartResponse);
    when(s3Mock.headObject(any(HeadObjectRequest.class))).thenReturn(mockHeadObjectResponse);

    stream.commit();

    verify(s3Mock).completeMultipartUpload(completeMultipartRequestCaptor.capture());

    assertNotNull(completeMultipartRequestCaptor.getValue());
    assertNull(completeMultipartRequestCaptor.getValue().ifNoneMatch());
  }

  private void commitThrowing(AwsServiceException exception) throws IOException {
    stream = new S3OutputStream(S3_TEST_KEY_NAME, new S3SinkConnectorConfig(super.createProps()), s3Mock);

    when(s3Mock.completeMultipartUpload(any(CompleteMultipartUploadRequest.class))).thenThrow(exception);
    when(s3Mock.createMultipartUpload(any(CreateMultipartUploadRequest.class))).thenReturn(mockCreateMultipartResponse);
    when(s3Mock.uploadPart(any(UploadPartRequest.class), any(RequestBody.class))).thenReturn(mockUploadPartResponse);

    stream.commit();
  }

  // FileExistsException extends RetriableException, so check the exact class.
  private void assertRetriableNoSuchUpload(int statusCode) {
    AwsServiceException exception = S3Exception.builder().statusCode(statusCode)
        .awsErrorDetails(AwsErrorDetails.builder().errorCode("NoSuchUpload").build())
        .build();

    RetriableException e = assertThrows(RetriableException.class, () -> commitThrowing(exception));
    assertEquals(RetriableException.class, e.getClass());
    assertTrue(e.getMessage().contains("upload-id-123"));
    verify(s3Mock, never()).headObject(any(HeadObjectRequest.class));
    verify(s3Mock, times(1)).abortMultipartUpload(any(AbortMultipartUploadRequest.class));
  }

  @Test
  public void testCompleteMultipartUploadThrowsRetriableWhenNoSuchUpload404() {
    assertRetriableNoSuchUpload(404);
  }

  @Test
  public void testCompleteMultipartUploadThrowsRetriableWhenNoSuchUpload200() {
    assertRetriableNoSuchUpload(200);
  }

  @Test
  public void testCompleteMultipartUploadWithoutErrorDetailsThrowsIOException() {
    AwsServiceException exception = S3Exception.builder().statusCode(400).message("no details").build();
    assertThrows(IOException.class, () -> commitThrowing(exception));
  }

  @Test(expected = IOException.class)
  public void testCompleteMultipartUploadRethrowsExceptionWhenAmazonS3Exception() throws IOException {
    Map<String, String> props = super.createProps();
    props.put(S3SinkConnectorConfig.ENABLE_CONDITIONAL_WRITES_CONFIG, "true");
    props.put(S3SinkConnectorConfig.ROTATE_SCHEDULE_INTERVAL_MS_CONFIG, "100");

    stream = new S3OutputStream(S3_TEST_KEY_NAME, new S3SinkConnectorConfig(props), s3Mock);

    AwsServiceException exception = S3Exception.builder().statusCode(409).message("file conflict")
        .awsErrorDetails(AwsErrorDetails.builder().errorCode("ConditionalRequestConflict").build())
        .build();

    when(s3Mock.completeMultipartUpload(any(CompleteMultipartUploadRequest.class))).thenThrow(exception);
    when(s3Mock.createMultipartUpload(any(CreateMultipartUploadRequest.class))).thenReturn(mockCreateMultipartResponse);
    when(s3Mock.uploadPart(any(UploadPartRequest.class), any(RequestBody.class))).thenReturn(mockUploadPartResponse);

    stream.commit();

    verify(s3Mock).completeMultipartUpload(completeMultipartRequestCaptor.capture());

    assertNotNull(completeMultipartRequestCaptor.getValue());
    assertNull(completeMultipartRequestCaptor.getValue().ifNoneMatch());
  }

  @Test(expected = ConnectException.class)
  public void testCompleteMultipartUploadWithIncorrectS3ResponseThrowsConnectException() throws IOException {
    Map<String, String> props = super.createProps();
    props.put(S3SinkConnectorConfig.ENABLE_CONDITIONAL_WRITES_CONFIG, "true");
    props.put(S3SinkConnectorConfig.ROTATE_SCHEDULE_INTERVAL_MS_CONFIG, "100");

    stream = new S3OutputStream(S3_TEST_KEY_NAME, new S3SinkConnectorConfig(props), s3Mock);

    AwsServiceException exception = S3Exception.builder().statusCode(412).message("file exists")
        .build();

    when(s3Mock.completeMultipartUpload(any(CompleteMultipartUploadRequest.class))).thenThrow(exception);
    when(s3Mock.createMultipartUpload(any(CreateMultipartUploadRequest.class))).thenReturn(mockCreateMultipartResponse);
    when(s3Mock.uploadPart(any(UploadPartRequest.class), any(RequestBody.class))).thenReturn(mockUploadPartResponse);
    when(s3Mock.headObject(any(HeadObjectRequest.class))).thenReturn(mockHeadObjectResponse);

    stream.commit();

    verify(s3Mock).completeMultipartUpload(completeMultipartRequestCaptor.capture());

    assertNotNull(completeMultipartRequestCaptor.getValue());
    assertNull(completeMultipartRequestCaptor.getValue().ifNoneMatch());
  }

  @Test
  public void testExplicitCompressionOverridesGlobal() throws Exception {
    Map<String, String> props = createProps();
    props.put(S3SinkConnectorConfig.COMPRESSION_TYPE_CONFIG, GZIP);
    stream = new S3OutputStream(S3_TEST_KEY_NAME, new S3SinkConnectorConfig(props), s3Mock,
        CompressionType.NONE);
    when(s3Mock.createMultipartUpload(any(CreateMultipartUploadRequest.class)))
        .thenReturn(mockCreateMultipartResponse);
    when(s3Mock.completeMultipartUpload(any(CompleteMultipartUploadRequest.class)))
        .thenReturn(mockCompleteMultipartResponse);
    when(s3Mock.uploadPart(any(UploadPartRequest.class), any(RequestBody.class)))
        .thenReturn(mockUploadPartResponse);

    assertEquals(stream, stream.wrapForCompression());
    stream.write("x".getBytes());
    stream.commit();
  }

  @Test
  public void testDefaultConstructorUsesGlobalCompression() throws Exception {
    Map<String, String> props = createProps();
    props.put(S3SinkConnectorConfig.COMPRESSION_TYPE_CONFIG, GZIP);
    stream = new S3OutputStream(S3_TEST_KEY_NAME, new S3SinkConnectorConfig(props), s3Mock);

    assertNotEquals(stream, stream.wrapForCompression());
  }

  @Test
  public void testExplicitConditionalWritesOverridesGlobal() throws Exception {
    Map<String, String> props = createProps();
    props.put(S3SinkConnectorConfig.ENABLE_CONDITIONAL_WRITES_CONFIG, "true");
    props.put(S3SinkConnectorConfig.ROTATE_SCHEDULE_INTERVAL_MS_CONFIG, "100");
    S3SinkConnectorConfig config = new S3SinkConnectorConfig(props);
    assertTrue(config.shouldEnableConditionalWrites());

    stream = new S3OutputStream(S3_TEST_KEY_NAME, config, s3Mock, CompressionType.NONE, false);

    assertFalse(readConditionalWritesField(stream));
  }

  @Test
  public void testDefaultConstructorInheritsConditionalWritesFromConfig() throws Exception {
    Map<String, String> props = createProps();
    props.put(S3SinkConnectorConfig.ENABLE_CONDITIONAL_WRITES_CONFIG, "true");
    props.put(S3SinkConnectorConfig.ROTATE_SCHEDULE_INTERVAL_MS_CONFIG, "100");
    S3SinkConnectorConfig config = new S3SinkConnectorConfig(props);
    stream = new S3OutputStream(S3_TEST_KEY_NAME, config, s3Mock);

    assertEquals(config.shouldEnableConditionalWrites(), readConditionalWritesField(stream));
  }

  private static boolean readConditionalWritesField(S3OutputStream out) throws Exception {
    java.lang.reflect.Field f = S3OutputStream.class.getDeclaredField("enableConditionalWrites");
    f.setAccessible(true);
    return (boolean) f.get(out);
  }

  @Test
  public void testCreateLogDoesNotContainObjectKey() throws Exception {
    // The object key embeds the encoded-partition path (a record field value under a field-based
    // partitioner), so the stream-creation INFO line must log only the bucket, not the key.
    String canaryKey = "topics/t/field=CANARY_OBJECT_KEY/t+0+0";
    try (LogCaptureAppender logs = LogCaptureAppender.attach(S3OutputStream.class)) {
      new S3OutputStream(canaryKey, connectorConfig, s3Mock);
      assertTrue(logs.anyMessageContains("Create S3OutputStream for bucket"));
      assertFalse(logs.anyMessageContains("CANARY_OBJECT_KEY"));
    }
  }

  @Test
  public void testCommitFailureLogsUploadIdNotObjectKey() throws Exception {
    // On a commit failure the ERROR line must not echo the object key (it embeds record field
    // values under a field-based partitioner); it should carry the opaque multipart upload id as
    // the debugging correlator instead.
    Map<String, String> props = super.createProps();
    props.put(S3SinkConnectorConfig.ENABLE_CONDITIONAL_WRITES_CONFIG, "true");
    props.put(S3SinkConnectorConfig.ROTATE_SCHEDULE_INTERVAL_MS_CONFIG, "100");

    String canaryKey = "topics/t/field=CANARY_OBJECT_KEY/t+0+0";
    stream = new S3OutputStream(canaryKey, new S3SinkConnectorConfig(props), s3Mock);

    AwsServiceException exception = S3Exception.builder().statusCode(409).message("file conflict")
        .awsErrorDetails(AwsErrorDetails.builder().errorCode("ConditionalRequestConflict").build())
        .build();

    when(s3Mock.completeMultipartUpload(any(CompleteMultipartUploadRequest.class))).thenThrow(exception);
    when(s3Mock.createMultipartUpload(any(CreateMultipartUploadRequest.class))).thenReturn(mockCreateMultipartResponse);
    when(s3Mock.uploadPart(any(UploadPartRequest.class), any(RequestBody.class))).thenReturn(mockUploadPartResponse);

    try (LogCaptureAppender logs = LogCaptureAppender.attach(S3OutputStream.class)) {
      assertThrows(IOException.class, () -> stream.commit());
      assertTrue(logs.anyMessageContains("Multipart upload failed to complete"));
      assertTrue(logs.anyMessageContains("upload-id-123"));
      assertFalse(logs.anyMessageContains("CANARY_OBJECT_KEY"));
    }
  }

  @Test
  public void testCommitAbortsMultipartUploadWhenCompleteFails() {
    AwsServiceException exception = S3Exception.builder().message("complete failed")
        .statusCode(500)
        .awsErrorDetails(AwsErrorDetails.builder().errorCode("InternalError").build())
        .build();

    when(s3Mock.completeMultipartUpload(any(CompleteMultipartUploadRequest.class))).thenThrow(exception);
    when(s3Mock.createMultipartUpload(any(CreateMultipartUploadRequest.class))).thenReturn(mockCreateMultipartResponse);
    when(s3Mock.uploadPart(any(UploadPartRequest.class), any(RequestBody.class))).thenReturn(mockUploadPartResponse);

    assertThrows(IOException.class, () -> stream.commit());
    verify(s3Mock, times(1)).abortMultipartUpload(any(AbortMultipartUploadRequest.class));
  }

  @Test
  public void testCommitAbortsMultipartUploadWhenFileExists() {
    Map<String, String> props = super.createProps();
    props.put(S3SinkConnectorConfig.ENABLE_CONDITIONAL_WRITES_CONFIG, "true");
    stream = new S3OutputStream(S3_TEST_KEY_NAME, new S3SinkConnectorConfig(props), s3Mock);

    AwsServiceException exception = S3Exception.builder().message("file exists")
        .statusCode(412).build();

    when(s3Mock.completeMultipartUpload(any(CompleteMultipartUploadRequest.class))).thenThrow(exception);
    when(s3Mock.createMultipartUpload(any(CreateMultipartUploadRequest.class))).thenReturn(mockCreateMultipartResponse);
    when(s3Mock.uploadPart(any(UploadPartRequest.class), any(RequestBody.class))).thenReturn(mockUploadPartResponse);
    when(s3Mock.headObject(any(HeadObjectRequest.class))).thenReturn(mockHeadObjectResponse);

    assertThrows(FileExistsException.class, () -> stream.commit());
    verify(s3Mock, times(1)).abortMultipartUpload(any(AbortMultipartUploadRequest.class));
  }

  @Test
  public void testCommitAbortsMultipartUploadWhenUploadPartFails() {
    when(s3Mock.createMultipartUpload(any(CreateMultipartUploadRequest.class))).thenReturn(mockCreateMultipartResponse);
    when(s3Mock.uploadPart(any(UploadPartRequest.class), any(RequestBody.class)))
        .thenThrow(SdkClientException.create("upload failed"));

    assertThrows(IOException.class, () -> stream.commit());
    verify(s3Mock, atLeastOnce()).abortMultipartUpload(any(AbortMultipartUploadRequest.class));
  }

  @Test
  public void testCommitDoesNotAbortMultipartUploadOnSuccess() throws IOException {
    when(s3Mock.completeMultipartUpload(any(CompleteMultipartUploadRequest.class))).thenReturn(mockCompleteMultipartResponse);
    when(s3Mock.createMultipartUpload(any(CreateMultipartUploadRequest.class))).thenReturn(mockCreateMultipartResponse);
    when(s3Mock.uploadPart(any(UploadPartRequest.class), any(RequestBody.class))).thenReturn(mockUploadPartResponse);

    stream.commit();
    verify(s3Mock, never()).abortMultipartUpload(any(AbortMultipartUploadRequest.class));
  }

  @Test
  public void testFailedAbortIsNotRepeatedOnClose() {
    when(s3Mock.createMultipartUpload(any(CreateMultipartUploadRequest.class))).thenReturn(mockCreateMultipartResponse);
    when(s3Mock.uploadPart(any(UploadPartRequest.class), any(RequestBody.class)))
        .thenThrow(SdkClientException.create("upload failed"));
    doThrow(SdkClientException.create("connection refused"))
        .when(s3Mock).abortMultipartUpload(any(AbortMultipartUploadRequest.class));

    assertThrows(IOException.class, () -> stream.commit());
    verify(s3Mock, times(1)).abortMultipartUpload(any(AbortMultipartUploadRequest.class));
  }
}
