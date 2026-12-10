package org.dcache.webdav;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.is;
import static org.junit.Assert.assertEquals;
import static org.mockito.BDDMockito.given;
import static org.mockito.Mockito.mock;

import java.net.UnknownHostException;
import java.util.Collections;
import java.util.Enumeration;
import java.util.List;
import java.util.Optional;
import javax.servlet.ServletContext;
import javax.servlet.http.HttpServletRequest;
import org.dcache.util.Checksum;
import org.dcache.util.ChecksumType;
import org.dcache.util.HttpExtHeader;
import org.junit.Test;

public class DcacheResourceFactoryTest {

    private static final Checksum ADLER32 = new Checksum(ChecksumType.ADLER32, "03da0195");
    private static final String SHA256_BASE64 = "47DEQpj8HBSa+/TImW+5JCeuQeRkm5NMpJWZG3hSuFU=";
    private static final Checksum SHA256 =
          Checksum.fromBase64Value(ChecksumType.SHA256, SHA256_BASE64);
    private static final String MD5_BASE64 = "1B2M2Y8AsgTpgAmY7PhCfg==";
    private static final Checksum MD5 = Checksum.fromBase64Value(ChecksumType.MD5_TYPE, MD5_BASE64);

    private static HttpServletRequest uploadWith(String... headers) {
        HttpServletRequest request = mock(HttpServletRequest.class);
        for (int i = 0; i < headers.length; i += 2) {
            given(request.getHeader(headers[i])).willReturn(headers[i + 1]);
        }
        return request;
    }

    @Test
    public void shouldTakeUploadChecksumsFromBothDigestHeaders() {
        HttpServletRequest request = uploadWith(
              HttpExtHeader.REPR_DIGEST, "sha-256=:" + SHA256_BASE64 + ":",
              HttpExtHeader.DIGEST, "adler32=03da0195");

        assertThat(DcacheResourceFactory.clientChecksums(request),
              containsInAnyOrder(ADLER32, SHA256));
    }

    @Test
    public void shouldTakeAllUploadChecksumsFromDigest() {
        HttpServletRequest request = uploadWith(HttpExtHeader.DIGEST,
              "adler32=03da0195,md5=" + MD5_BASE64);

        assertThat(DcacheResourceFactory.clientChecksums(request),
              containsInAnyOrder(ADLER32, MD5));
    }

    @Test
    public void shouldTakeUploadChecksumFromDigestWhenReprDigestHasNoKnownAlgorithm() {
        HttpServletRequest request = uploadWith(
              HttpExtHeader.REPR_DIGEST, "unknown-algorithm=:AAAA:",
              HttpExtHeader.DIGEST, "adler32=03da0195");

        assertThat(DcacheResourceFactory.clientChecksums(request), contains(ADLER32));
    }

    /**
     * Want-Digest asks for a checksum in the response; it carries none (issue #8383).
     */
    @Test
    public void shouldNotTakeUploadChecksumFromWantDigest() {
        HttpServletRequest request = uploadWith(
              HttpExtHeader.WANT_DIGEST, "adler32",
              HttpExtHeader.WANT_REPR_DIGEST, "sha-256");

        assertThat(DcacheResourceFactory.clientChecksums(request), is(empty()));
    }

    @Test
    public void shouldFindSciTagHeaderIgnoringCase() {
        HttpServletRequest request = mock(HttpServletRequest.class);
        given(request.getHeaderNames()).willReturn(Collections.enumeration(List.of("scitag")));
        given(request.getHeader("scitag")).willReturn("313");

        Optional<String> header =
              DcacheResourceFactory.findHeaderIgnoreCase(request, "SciTag");

        assertThat(header.isPresent(), is(true));
        assertThat(header.get(), is("313"));
    }

    @Test
    public void shouldFindTransferHeaderSciTagIgnoringCase() {
        HttpServletRequest request = mock(HttpServletRequest.class);
        given(request.getHeaderNames()).willReturn(
              Collections.enumeration(List.of("transferheaderscitag")));
        given(request.getHeader("transferheaderscitag")).willReturn("777");

        Optional<String> header =
              DcacheResourceFactory.findHeaderIgnoreCase(request, "TransferHeaderSciTag");

        assertThat(header.isPresent(), is(true));
        assertThat(header.get(), is("777"));
    }

    @Test
    public void shouldFallbackToServletHeaderLookup() {
        HttpServletRequest request = mock(HttpServletRequest.class);
        given(request.getHeaderNames()).willReturn(null);
        given(request.getHeader("SciTag")).willReturn("313");

        Optional<String> header =
              DcacheResourceFactory.findHeaderIgnoreCase(request, "SciTag");

        assertThat(header.isPresent(), is(true));
        assertThat(header.get(), is("313"));
    }

    @Test
    public void testWantDigestShouldPreferRfc9530Header() {
        Enumeration<String> e1 = Collections.enumeration(List.of("sha-256", "adler32"));
        Enumeration<String> e2 = Collections.enumeration(List.of("sha-256"));
        HttpServletRequest request = mock(HttpServletRequest.class);
        ServletContext servletContext = mock(ServletContext.class);
        given(request.getMethod()).willReturn("PUT");
        given(request.getRequestURL()).willReturn(new StringBuffer("http://localhost/test"));
        given(request.getHeaders(HttpExtHeader.WANT_DIGEST)).willReturn(e1);
        given(request.getHeaders(HttpExtHeader.WANT_REPR_DIGEST)).willReturn(e2);

        new io.milton.servlet.ServletRequest(request, servletContext);

        assertEquals("sha-256", DcacheResourceFactory.wantDigest(HttpExtHeader.WANT_REPR_DIGEST).get());
    }
}
