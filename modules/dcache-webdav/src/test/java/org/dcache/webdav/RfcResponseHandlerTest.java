package org.dcache.webdav;

import static org.mockito.BDDMockito.given;
import static org.mockito.BDDMockito.then;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;

import io.milton.http.Request;
import io.milton.http.Response;
import io.milton.http.webdav.WebDavResponseHandler;
import io.milton.servlet.ServletRequest;
import jakarta.servlet.ServletContext;
import jakarta.servlet.http.HttpServletRequest;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import org.dcache.util.HttpExtHeader;
import org.junit.Test;
import org.mockito.ArgumentMatchers;

public class RfcResponseHandlerTest {

    private static final String SHA256_BASE64 = "47DEQpj8HBSa+/TImW+5JCeuQeRkm5NMpJWZG3hSuFU=";
    private static final String DIGEST_VALUE = "sha-256=" + SHA256_BASE64 ;
    private static final String REPR_DIGEST_VALUE = "sha-256=:" + SHA256_BASE64 + ":";

    private static HttpServletRequest requestWith(String wantDigest, String wantReprDigest) {
        HttpServletRequest req = mock(HttpServletRequest.class);
        given(req.getMethod()).willReturn("GET");
        given(req.getRequestURL()).willReturn(new StringBuffer("http://localhost/test"));
        given(req.getHeaders(HttpExtHeader.WANT_DIGEST)).willReturn(wantDigest == null
              ? Collections.emptyEnumeration()
              : Collections.enumeration(List.of(wantDigest)));
        given(req.getHeaders(HttpExtHeader.WANT_REPR_DIGEST)).willReturn(wantReprDigest == null
              ? Collections.emptyEnumeration()
              : Collections.enumeration(List.of(wantReprDigest)));
        return req;
    }

    @Test
    public void shouldSetDigestHeaderForRfc3230Request() {
        HttpServletRequest req = requestWith("sha-256", null);
        new ServletRequest(req, mock(ServletContext.class));

        DcacheFileResource resource = mock(DcacheFileResource.class);
        given(resource.getRfcDigest(HttpExtHeader.WANT_DIGEST)).willReturn(Optional.of(DIGEST_VALUE));
        Response response = mock(Response.class);

        RfcResponseHandler.wrap(mock(WebDavResponseHandler.class))
              .respondHead(resource, response, mock(Request.class));

        then(response).should().setNonStandardHeader(HttpExtHeader.DIGEST, DIGEST_VALUE);
        then(response).should(never())
              .setNonStandardHeader(ArgumentMatchers.eq(HttpExtHeader.REPR_DIGEST), ArgumentMatchers.anyString());
    }

    @Test
    public void shouldSetReprDigestHeaderForRfc9530Request() {
        HttpServletRequest req = requestWith(null, "sha-256");
        new ServletRequest(req, mock(ServletContext.class));

        DcacheFileResource resource = mock(DcacheFileResource.class);
        given(resource.getRfcDigest(HttpExtHeader.WANT_REPR_DIGEST)).willReturn(Optional.of(REPR_DIGEST_VALUE));
        Response response = mock(Response.class);

        RfcResponseHandler.wrap(mock(WebDavResponseHandler.class))
              .respondHead(resource, response, mock(Request.class));

        then(response).should().setNonStandardHeader(HttpExtHeader.REPR_DIGEST, REPR_DIGEST_VALUE);
        then(response).should(never())
              .setNonStandardHeader(ArgumentMatchers.eq(HttpExtHeader.DIGEST), ArgumentMatchers.anyString());
    }

    @Test
    public void shouldSetBothHeadersWhenBothRequestedAndAvailable() {
        HttpServletRequest req = requestWith("sha-256", "sha-256");
        new ServletRequest(req, mock(ServletContext.class));

        DcacheFileResource resource = mock(DcacheFileResource.class);
        given(resource.getRfcDigest(HttpExtHeader.WANT_REPR_DIGEST)).willReturn(Optional.of(REPR_DIGEST_VALUE));
        given(resource.getRfcDigest(HttpExtHeader.WANT_DIGEST)).willReturn(Optional.of(DIGEST_VALUE));
        Response response = mock(Response.class);

        RfcResponseHandler.wrap(mock(WebDavResponseHandler.class))
              .respondHead(resource, response, mock(Request.class));

        then(response).should().setNonStandardHeader(HttpExtHeader.REPR_DIGEST, REPR_DIGEST_VALUE);
        then(response).should().setNonStandardHeader(HttpExtHeader.DIGEST, DIGEST_VALUE);
    }

    /**
     * RFC 9530 has no adler32: a file with only an adler32 checksum can answer only Want-Digest,
     * also when the client sent Want-Repr-Digest as well.
     */
    @Test
    public void shouldSetDigestWhenReprDigestCannotBeAnswered() {
        HttpServletRequest req = requestWith("adler32", "sha-256");
        new ServletRequest(req, mock(ServletContext.class));

        DcacheFileResource resource = mock(DcacheFileResource.class);
        given(resource.getRfcDigest(HttpExtHeader.WANT_REPR_DIGEST)).willReturn(Optional.empty());
        given(resource.getRfcDigest(HttpExtHeader.WANT_DIGEST)).willReturn(Optional.of("adler32=03da0195"));
        Response response = mock(Response.class);

        RfcResponseHandler.wrap(mock(WebDavResponseHandler.class))
              .respondHead(resource, response, mock(Request.class));

        then(response).should().setNonStandardHeader(HttpExtHeader.DIGEST, "adler32=03da0195");
        then(response).should(never())
              .setNonStandardHeader(ArgumentMatchers.eq(HttpExtHeader.REPR_DIGEST), ArgumentMatchers.anyString());
    }
}
