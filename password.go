package clickhouse

import (
	"context"
	"fmt"
)

// GetPasswordFunc returns the password for Auth.Username. See Options.GetPassword.
type GetPasswordFunc = func(ctx context.Context) (string, error)

// password returns the result of GetPassword, or Auth.Password if GetPassword is not set.
func (o *Options) password(ctx context.Context) (string, error) {
	if o.GetPassword == nil {
		return o.Auth.Password, nil
	}

	password, err := o.GetPassword(ctx)
	if err != nil {
		return "", fmt.Errorf("failed to get password: %w", err)
	}
	// Over HTTPS, an empty password selects SSL certificate authentication.
	if password == "" {
		return "", ErrGetPasswordEmpty
	}
	return password, nil
}

// nativeAuth returns the credentials for the handshake of a new native connection.
func nativeAuth(ctx context.Context, opt *Options) (Auth, error) {
	auth := opt.Auth
	if useJWTAuth(opt) {
		jwt, err := opt.GetJWT(ctx)
		if err != nil {
			return Auth{}, fmt.Errorf("failed to get JWT: %w", err)
		}

		auth.Username = jwtAuthMarker
		auth.Password = jwt
		return auth, nil
	}

	password, err := opt.password(ctx)
	if err != nil {
		return Auth{}, err
	}
	auth.Password = password
	return auth, nil
}
