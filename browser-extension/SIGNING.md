# Publish a BookPilot Library Actions update

Keep the existing add-on ID, `library-actions@bookpilot.local`. Increment the version in the manifest and npm metadata. Run the extension tests and build the upload ZIP from the repository root.

```sh
npm ci --prefix browser-extension --ignore-scripts
node tests/test_library_extension.cjs
python -m unittest tests.test_extension_release
python scripts/build_library_extension.py --lint
```

In the [existing Mozilla add-on](https://addons.mozilla.org/en-US/developers/addon/bookpilot-library-actions/versions), select New Version and choose **On this site**. Upload the ZIP from `outputs/releases/` and select desktop Firefox. The package contains readable source. See [reviewer notes](REVIEWER_NOTES.md) and the [privacy policy](PRIVACY.md). Once Mozilla publishes the version, Firefox distributes the update through the public listing.
